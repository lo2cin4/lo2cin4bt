from __future__ import annotations

import hashlib
import json
import re
import secrets
import shutil
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

from backtester.BacktestResult_backtester import CashLedgerOnlyResult, CashValuationResult
from backtester.EngineRequest_backtester import validate_canonical_candidate_id

from backtester.StrategyRunConfig_backtester import (
    normalize_strategy_run_config,
    plan_strategy_execution,
)
from app.api.labels import (
    build_trading_identity,
    canonical_artifact_filename,
)

from runtime_contracts.candidate_detail_locator import (
    LOCATOR_READER,
    LOCATOR_SCHEMA_VERSION,
    build_candidate_detail_locator,
    load_candidate_detail_index,
)
from runtime_contracts.windows_path_io import is_file as io_is_file, io_path, read_text as io_read_text
from .module_identity import VALIDATION_WORKFLOW_CANONICAL, module_matches
from .result_package import ResultPackageStore

# Mixin attributes are supplied by AppRuntimeService composition.
# mypy: disable-error-code="attr-defined"


class _ArtifactStoreMixin:
    @staticmethod
    def _read_json_artifact(path: Path) -> Any:
        try:
            return json.loads(io_read_text(path, encoding="utf-8-sig"))
        except (OSError, UnicodeError, json.JSONDecodeError) as exc:
            raise ValueError(f"Unable to read JSON artifact {path}: {exc}") from exc

    def _load_saved_autorunner_reporting_context(
        self, run_id: str, *, financial_integrity_receipt: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Accept only caller-trusted, previously sealed Matrix financial bytes."""
        import pyarrow.parquet as pq
        from backtester.RuntimeContracts_backtester import build_canonical_result_bundle

        root = self.registry.resolve_run_paths(run_id)["snapshot_dir"].resolve()
        managed = root / "managed_artifacts"
        canonical_path = root / "canonical_result_bundle.json"
        if not io_is_file(canonical_path):
            # Only a missing normal root authority may use the explicitly
            # trusted managed native authority; corrupt existing roots fail.
            if Path(io_path(canonical_path)).exists() or Path(io_path(canonical_path)).is_symlink():
                raise ValueError("saved canonical root is not a regular authority")
            receipt = financial_integrity_receipt
            raw_path = receipt.get("canonical_path") if isinstance(receipt, dict) else None
            expected_sha = receipt.get("canonical_sha256") if isinstance(receipt, dict) else None
            if not raw_path or not expected_sha:
                raise ValueError("trusted receipt is missing canonical authority identity")
            supplied = Path(io_path(raw_path))
            if supplied.is_symlink():
                raise ValueError("saved canonical authority is a symlink")
            canonical_path = supplied.resolve(strict=True)
            canonical_path.relative_to(Path(io_path(managed)).resolve(strict=True))
            if not canonical_path.is_file():
                raise ValueError("saved canonical authority is not an owned regular file")
            digest = hashlib.sha256()
            with canonical_path.open("rb") as stream:
                for block in iter(lambda: stream.read(1024 * 1024), b""):
                    digest.update(block)
            if digest.hexdigest() != expected_sha:
                raise ValueError("trusted canonical authority SHA mismatch")
        canonical = self._read_json_artifact(canonical_path)
        candidates = canonical.get("candidates") or []
        rebuilt = build_canonical_result_bundle(
            run_id=run_id, candidates=candidates,
            table_paths=canonical.get("bundle_paths") or {},
            artifact_paths=canonical.get("artifact_paths") or [],
            artifact_type=canonical.get("artifact_type"),
            result_table_kernel=canonical.get("result_table_kernel") or "",
        )
        count = len(candidates)
        validation = self._read_json_artifact(root / "result_validation_report.json")
        reports = validation.get("reports") or []
        if (not count or canonical.get("run_id") != run_id
                or canonical.get("candidate_count") != count
                or canonical.get("bundle_hash") != rebuilt["bundle_hash"]
                or canonical.get("result_hashes") != rebuilt["result_hashes"]
                or canonical.get("validation") != rebuilt["validation"]
                or validation.get("status") != "valid"
                or validation.get("validated_results") != count
                or len(reports) != count
                or [r.get("result_hash") for r in reports] != rebuilt["result_hashes"]
                or any(r.get("status") != "valid" for r in reports)):
            raise ValueError("saved canonical financial validation identity mismatch")
        summary_path = managed / "portfolio" / "portfolio_matrix_summary.json"
        summary = self._read_json_artifact(summary_path)
        rows = summary.get("rows") or []
        ids = [str(c.get("strategy_id") or "") for c in candidates]
        if (summary.get("run_id") != run_id or summary.get("candidate_count") != count
                or len(rows) != count or len(set(ids)) != count
                or [r.get("backtest_id") for r in rows] != ids
                or [r.get("result_validation", {}).get("result_hash") for r in rows]
                != rebuilt["result_hashes"]):
            raise ValueError("saved Matrix summary candidate identity mismatch")
        index = load_candidate_detail_index(
            summary.get("shared_artifact_metadata") or {}, managed_root=managed
        )

        def owned_path(value: str) -> Path:
            if value.startswith("\\\\?\\UNC\\"):
                value = "\\\\" + value[8:]
            elif value.startswith("\\\\?\\"):
                value = value[4:]
            if Path(io_path(value)).is_symlink():
                raise ValueError("saved financial path is a symlink")
            path = Path(value).resolve()
            path.relative_to(managed.resolve())
            if Path(io_path(path)).is_symlink() or not io_is_file(path):
                raise ValueError("saved financial path is not an owned regular file")
            return path

        authoritative = {owned_path(index["index_path"])}
        authoritative.update(owned_path(v) for values in index["table_paths"].values()
                             for v in values)
        authoritative.update(owned_path(v) for v in canonical["artifact_paths"])
        authoritative.update(owned_path(v) for v in canonical["bundle_paths"].values())
        receipt = financial_integrity_receipt
        if (not isinstance(receipt, dict) or receipt.get("run_id") != run_id
                or receipt.get("bundle_hash") != canonical["bundle_hash"]
                or receipt.get("canonical_candidate_count") != count
                or receipt.get("validation_status") != "valid"
                or receipt.get("validated_results") != count
                or receipt.get("hashes_match_validation_report") is not True):
            raise ValueError("trusted financial integrity receipt identity mismatch")
        recorded = receipt.get("finalized_parquet_footers_readable") or []
        expected = {owned_path(r["path"]): r for r in recorded}
        if len(expected) != len(recorded) or set(expected) != authoritative:
            raise ValueError("trusted financial receipt path set must match all formal tables")
        for path, record in expected.items():
            digest = hashlib.sha256()
            with Path(io_path(path)).open("rb") as stream:
                for block in iter(lambda: stream.read(1024 * 1024), b""):
                    digest.update(block)
            if (digest.hexdigest() != record.get("sha256")
                    or pq.ParquetFile(str(io_path(path))).metadata.num_rows != record.get("rows")):
                raise ValueError(f"trusted financial receipt SHA/row count mismatch: {path.name}")
        return {
            "canonical": canonical, "summary": summary,
            "summary_path": summary_path, "financial_paths": sorted(authoritative),
            "backtest_results": {
                "result_type": "portfolio", "portfolio_matrix_summary": summary,
                "exported_files": [str(p) for p in sorted(authoritative)],
                "validated_canonical_bundle_path": str(canonical_path),
                "execution_plan_path": str(root / "execution_plan.json"),
            },
        }

    def _prepare_managed_autorunner_outputs(
        self, run_id: str, config_data: Any
    ) -> None:
        managed_root = (
            self.registry.build_run_paths(run_id)["snapshot_dir"] / "managed_artifacts"
        )
        metric_dir = managed_root / "metricstracker"
        portfolio_dir = managed_root / "portfolio"
        stat_dir = managed_root / "statanalyser"
        metric_dir.mkdir(parents=True, exist_ok=True)
        portfolio_dir.mkdir(parents=True, exist_ok=True)
        stat_dir.mkdir(parents=True, exist_ok=True)

        backtester_cfg = getattr(config_data, "backtester_config", {})
        if isinstance(backtester_cfg, dict):
            export_cfg = backtester_cfg.setdefault("export_config", {})
            if isinstance(export_cfg, dict):
                raw = self._dict_or_empty(getattr(config_data, 'raw_config', {}))
                request = self._dict_or_empty(getattr(config_data, 'engine_request', {}))
                perpetual = ('perpetual_execution_spec' in self._dict_or_empty(request.get('simulation'))
                    or 'perpetual_execution_config' in self._dict_or_empty(raw.get('simulation')))
                export_cfg["output_dir"] = str(managed_root if perpetual else portfolio_dir)

        stat_cfg = getattr(config_data, "statanalyser_config", {})
        if isinstance(stat_cfg, dict):
            report_cfg = stat_cfg.setdefault("report", {})
            if isinstance(report_cfg, dict):
                report_cfg["output_dir"] = str(stat_dir)

    def _prepare_managed_statanalyser_outputs(
        self, run_id: str, config_data: Any
    ) -> None:
        managed_root = (
            self.registry.build_run_paths(run_id)["snapshot_dir"] / "managed_artifacts"
        )
        stat_dir = managed_root / "statanalyser"
        stat_dir.mkdir(parents=True, exist_ok=True)
        stat_cfg = getattr(config_data, "statanalyser_config", {})
        if isinstance(stat_cfg, dict):
            report_cfg = stat_cfg.setdefault("report", {})
            if isinstance(report_cfg, dict):
                report_cfg["output_dir"] = str(stat_dir)

    @staticmethod
    def _existing_paths(paths: Sequence[Optional[Path]]) -> List[Path]:
        rows: List[Path] = []
        seen: set[str] = set()
        for path in paths:
            if path is None:
                continue
            resolved = Path(path)
            if not io_is_file(resolved):
                continue
            key = str(resolved.resolve())
            if key in seen:
                continue
            seen.add(key)
            rows.append(resolved)
        return rows

    def _artifact_sidecars(self, primary: Path) -> List[Path]:
        base = primary.with_suffix("")
        candidates = [
            base.with_name(base.name + "_metadata.json"),
            base.with_name(base.name + "_audit.json"),
            base.with_name(base.name + "_audit.parquet"),
        ]
        return [item for item in candidates if io_is_file(item)]

    def _collect_autorunner_artifacts(
        self,
        *,
        backtest_results: Dict[str, Any],
        metrics_summary: Optional[Dict[str, Any]],
        stat_summary: Optional[Dict[str, Any]],
    ) -> List[Path]:
        rows: List[Path] = []
        for child in backtest_results.get("cash_matrix_results") or []:
            rows.extend(self._collect_autorunner_artifacts(backtest_results=child,metrics_summary=None,stat_summary=None))
        cash_result = backtest_results.get("cash_ledger_result")
        if isinstance(cash_result, CashLedgerOnlyResult):
            for key in ("financial_events", "fill_lineage", "execution_projection"):
                ref = cash_result.artifacts.get(key)
                if isinstance(ref, dict) and ref.get("path"):
                    rows.append(Path(str(ref["path"])))
                    if key in {"fill_lineage", "execution_projection"} and ref.get("manifest_path"):
                        rows.append(Path(str(ref["manifest_path"])))
        valuation_result = backtest_results.get("cash_valuation_result")
        if isinstance(valuation_result, CashValuationResult):
            ref = valuation_result.artifacts.get("valuation_series")
            if isinstance(ref, dict):
                for field in ("path", "manifest_path"):
                    if ref.get(field):
                        rows.append(Path(str(ref[field])))
        valuation_artifacts = backtest_results.get("cash_valuation_artifacts")
        if isinstance(valuation_artifacts, dict):
            for field in ("summary_path", "manifest_path"):
                if valuation_artifacts.get(field):
                    rows.append(Path(str(valuation_artifacts[field])))
        exported_files = [
            Path(item)
            for item in backtest_results.get("exported_files", [])
            if isinstance(item, str) and item.strip()
        ]
        metric_roots_seen: set[Path] = set()
        audit_row_dirs_seen: set[Path] = set()
        for path in exported_files:
            rows.append(path)
            rows.extend(self._artifact_sidecars(path))
            if path.parent not in audit_row_dirs_seen:
                audit_row_dirs_seen.add(path.parent)
                rows.extend(sorted(path.parent.glob("*_audit_rows_*.jsonl")))
            managed_root = path.parent.parent
            metric_root = managed_root / "metricstracker"
            if metric_root not in metric_roots_seen:
                metric_roots_seen.add(metric_root)
                rows.extend(self._collect_directory_artifacts(metric_root))

        if isinstance(metrics_summary, dict):
            for task in metrics_summary.get("tasks", []):
                if not isinstance(task, dict):
                    continue
                # Exporters may declare metadata independently of the primary
                # filename. Keep that explicit artifact instead of relying on
                # a filename convention or scanning another output directory.
                metadata_path = task.get("metadata_path")
                if isinstance(metadata_path, str) and metadata_path.strip():
                    rows.append(Path(metadata_path))
                output_path = task.get("output_path")
                if isinstance(output_path, str) and output_path.strip():
                    metric_path = Path(output_path)
                    rows.append(metric_path)
                    rows.extend(self._artifact_sidecars(metric_path))
                    if metric_path.parent not in audit_row_dirs_seen:
                        audit_row_dirs_seen.add(metric_path.parent)
                        rows.extend(
                            sorted(metric_path.parent.glob("*_audit_rows_*.jsonl"))
                        )

        if isinstance(stat_summary, dict):
            rows.extend(self._collect_statanalyser_artifacts(stat_summary))

        return self._existing_paths(rows)

    def _write_portfolio_matrix_summary(
        self,
        run_id: str,
        backtest_results: Dict[str, Any],
    ) -> Optional[Path]:
        summary = backtest_results.get("portfolio_matrix_summary")
        if not isinstance(summary, dict):
            return None
        rows = summary.get("rows")
        if not isinstance(rows, list) or not rows:
            return None
        payload = dict(summary)
        payload["run_id"] = run_id
        payload["generated_at"] = self._now_iso()
        shared_metadata = payload.get("shared_artifact_metadata")
        # Every new matrix row carries the same versioned locator.  The detail
        # package is materialized by the shared reader from the immutable Rust
        # tables, so no strategy/provider-specific path is persisted here.
        normalized_rows: List[Dict[str, Any]] = []
        for raw_row in rows:
            if not isinstance(raw_row, dict):
                raise ValueError("portfolio matrix summary rows must be objects")
            row = dict(raw_row)
            candidate_id = str(row.get("backtest_id") or "").strip()
            if candidate_id:
                descriptor = row.get("candidate_detail_artifact")
                if (
                    not isinstance(descriptor, dict)
                    and isinstance(shared_metadata, dict)
                    and shared_metadata.get("schema_version")
                    == "shared_matrix_artifact_metadata.v2"
                ):
                    descriptor = {
                        "schema_version": "candidate_artifact_descriptor.v1",
                        "contract_id": "lo2cin4bt.candidate_detail_artifact.v1",
                        "artifact_type": "backtest_candidate_detail",
                        "storage_mode": "shared_columnar",
                        "run_id": run_id,
                        "storage_run_id": shared_metadata.get("storage_run_id"),
                        "candidate_id": candidate_id,
                        "index_schema": "candidate_detail_index.v1",
                        "index_ref": {"candidate_id": candidate_id, "candidate_index": None},
                    }
                if isinstance(descriptor, dict) and descriptor.get(
                    "storage_mode"
                ) == "shared_columnar":
                    descriptor = dict(descriptor)
                    storage_run_id = str(
                        descriptor.get("storage_run_id")
                        or descriptor.get("artifact_run_id")
                        or descriptor.get("run_id")
                        or ""
                    ).strip()
                    if not storage_run_id:
                        raise ValueError(
                            "shared candidate artifact is missing storage run identity"
                        )
                    descriptor["storage_run_id"] = storage_run_id
                    descriptor["run_id"] = run_id
                    if descriptor.get("index_schema") == "candidate_detail_index.v1":
                        descriptor.pop("locator_path", None)
                        descriptor.pop("locator_schema", None)
                    row["candidate_detail_artifact"] = descriptor
                row["candidate_detail_locator"] = build_candidate_detail_locator(
                    run_id, candidate_id
                )
            normalized_rows.append(row)
        payload["rows"] = normalized_rows
        payload["candidate_detail_contract"] = {
            "schema_version": LOCATOR_SCHEMA_VERSION,
            "reader": LOCATOR_READER,
            "materialization": "on_demand_atomic_cache",
        }
        output_dir = (
            self.registry.build_run_paths(run_id)["snapshot_dir"]
            / "managed_artifacts"
            / "portfolio"
        )
        Path(io_path(output_dir)).mkdir(parents=True, exist_ok=True)
        path = output_dir / "portfolio_matrix_summary.json"
        Path(io_path(path)).write_text(
            json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        return path

    def _collect_statanalyser_artifacts(
        self,
        stat_summary: Optional[Dict[str, Any]],
    ) -> List[Path]:
        rows: List[Path] = []
        if not isinstance(stat_summary, dict):
            return rows
        for report_path in stat_summary.get("report_paths", []):
            if isinstance(report_path, str) and report_path.strip():
                rows.append(Path(report_path))
        return self._existing_paths(rows)

    def _collect_directory_artifacts(self, directory: Path) -> List[Path]:
        io_directory = Path(io_path(directory))
        if not io_directory.is_dir():
            return []
        return self._existing_paths(
            [directory / path.relative_to(io_directory)
             for path in io_directory.rglob("*") if path.is_file()]
        )

    def _identity_for_config_data(
        self,
        run_id: str,
        module: str,
        config_file: Path,
        config_data: Any,
    ) -> Dict[str, str]:
        return build_trading_identity(
            module=module,
            config_filename=config_file.name,
            semantic_label=self._semantic_label_from_config(config_file),
            run_id=run_id,
            raw_config=getattr(config_data, "raw_config", {}),
            dataloader_config=getattr(config_data, "dataloader_config", {}),
            backtester_config=getattr(config_data, "backtester_config", {}),
            wfa_config=getattr(config_data, "wfa_config", {}),
        )

    def _normalize_managed_artifact_names(
        self,
        *,
        run_id: str,
        module: str,
        config_file: Path,
        config_data: Any,
        artifacts: List[Path],
        preserve_paths: Sequence[Path] = (),
    ) -> List[Path]:
        identity = self._identity_for_config_data(
            run_id, module, config_file, config_data
        )
        rows: List[Path] = []
        rename_map: Dict[Path, Path] = {}
        planned_targets: set[Path] = set()
        # An index binds exact table paths in every export layout, including
        # single-candidate bundles stored directly in the portfolio directory.
        # Stream only its path column; memory scales with unique table parts,
        # not the number of candidate rows.
        indexed_paths: set[Path] = set()
        preserved_paths = {Path(io_path(path)).resolve(strict=True) for path in preserve_paths}
        for artifact in artifacts:
            if not artifact.name.endswith("candidate_detail_index.parquet"):
                continue
            import pyarrow.parquet as pq

            indexed_paths.add(artifact.resolve())
            index = pq.ParquetFile(io_path(artifact))
            for batch in index.iter_batches(batch_size=8192, columns=["path"]):
                indexed_paths.update(Path(value).resolve() for value in batch.column(0).to_pylist())
        for path in artifacts:
            # Shared candidate indexes persist these content-addressed names.
            # Renaming them after index publication makes every detail locator stale.
            if (Path(io_path(path)).resolve() in preserved_paths
                    or path.resolve() in indexed_paths or path.parent.name.endswith("_shared_parts")):
                rows.append(path)
                continue
            artifact_type, _, _ = self._classify_artifact(path)
            if not artifact_type:
                rows.append(path)
                continue
            if artifact_type in {
                "tradable_benchmark_account_file.v1",
                "cash_financial_events.v1",
                "cash_fill_lineage.v1",
                "cash_fill_lineage_manifest.v1",
                "cash_valuation_series.v1",
                "cash_valuation_series_manifest.v1",
                "cash_valuation_result.v1",
                "cash_valuation_result_manifest.v1",
                "perpetual_account_history.v1",
                "perpetual_fills.v1",
                "perpetual_valuation_series.v1",
                "perpetual_backtest_result.v1",
            }:
                # Cash readers resolve immutable Rust artifacts by their
                # versioned names and manifests bind those exact paths.
                rows.append(path)
                continue
            suffix = self._artifact_suffix(path)
            target_name = canonical_artifact_filename(
                identity=identity,
                artifact_type=artifact_type,
                source_name=path.name,
                suffix=suffix,
            )
            target = path.with_name(target_name)
            if target == path:
                rows.append(path)
                continue
            target = self._dedupe_target_path(target, planned_targets=planned_targets)
            planned_targets.add(target)
            rename_map[path] = target

        for source, target in rename_map.items():
            if not io_is_file(source):
                continue
            Path(io_path(source)).replace(io_path(target))
            rows.append(target)

        renamed_sources = set(rename_map.keys())
        for path in artifacts:
            if path not in renamed_sources:
                rows.append(path)
        # These are still unpublished run-owned metadata files. Keep exact
        # artifact references in sync before the result package hashes them.
        path_names = {str(source): str(target) for source, target in rename_map.items()}
        path_names.update({source.as_posix(): target.as_posix() for source, target in rename_map.items()})

        # Only the two bundle schemas emitted by the portfolio exporter own
        # these top-level locators. Never traverse candidate configs, labels,
        # source identities, arbitrary JSON, or published shared indexes.
        schemas = {
            "canonical_result_bundle.v1",
            "multi_asset_portfolio_bundle_validation.v1",
        }
        table_roles = {
            "equity_curve", "execution_equity_curve", "holdings",
            "rebalance_audit", "rebalance_trades", "risk_gate_events",
            "asset_trade_ledger", "asset_fill_ledger", "asset_ledger_summary",
            "asset_pnl_ledger",
        }
        for path in self._existing_paths(rows):
            if path.suffix.lower() != ".json" or path.parent.name.endswith("_shared_parts"):
                continue
            role, _, _ = self._classify_artifact(path)
            if role not in {"portfolio_metadata_json", "portfolio_run_validation_json"}:
                continue
            original = json.loads(io_read_text(path, encoding="utf-8"))
            if not isinstance(original, dict) or original.get("schema_version") not in schemas:
                continue
            updated = dict(original)
            if isinstance(original.get("bundle_paths"), dict):
                updated["bundle_paths"] = {
                    key: path_names.get(value, value)
                    if key in table_roles and isinstance(value, str) else value
                    for key, value in original["bundle_paths"].items()
                }
            if isinstance(original.get("artifact_paths"), list):
                updated["artifact_paths"] = [
                    path_names.get(value, value) if isinstance(value, str) else value
                    for value in original["artifact_paths"]
                ]
            if updated != original:
                if original["schema_version"] == "canonical_result_bundle.v1":
                    from backtester.RuntimeContracts_backtester import build_canonical_result_bundle

                    updated["bundle_hash"] = build_canonical_result_bundle(
                        run_id=updated.get("run_id", ""),
                        candidates=updated.get("candidates", []),
                        table_paths=updated.get("bundle_paths", {}),
                        artifact_paths=updated.get("artifact_paths", []),
                        artifact_type=updated.get("artifact_type", "multi_asset_portfolio_matrix_bundle"),
                        result_table_kernel=updated.get("result_table_kernel", ""),
                    )["bundle_hash"]
                Path(io_path(path)).write_text(json.dumps(updated, ensure_ascii=False, indent=2), encoding="utf-8")
        return self._existing_paths(rows)

    @staticmethod
    def _dedupe_target_path(
        target: Path, *, planned_targets: Optional[set[Path]] = None
    ) -> Path:
        planned_targets = planned_targets or set()
        if not Path(io_path(target)).exists() and target not in planned_targets:
            return target
        stem = target.stem
        suffix = target.suffix
        for index in range(2, 10000):
            candidate = target.with_name(f"{stem}_{index}{suffix}")
            if not Path(io_path(candidate)).exists() and candidate not in planned_targets:
                return candidate
        return target.with_name(f"{stem}_{secrets.token_hex(3)}{suffix}")

    @staticmethod
    def _artifact_suffix(path: Path) -> str:
        name = path.name.lower()
        objective = ""
        if "_ranking_sharpe" in name:
            objective = "ranking-sharpe"
        elif "_ranking_calmar" in name:
            objective = "ranking-calmar"
        elif "_wfa_candidate_diagnostics_sharpe" in name:
            objective = "candidate-diagnostics-sharpe"
        elif "_wfa_candidate_diagnostics_calmar" in name:
            objective = "candidate-diagnostics-calmar"
        elif "_wfa_sharpe" in name:
            objective = "wfa-sharpe"
        elif "_wfa_calmar" in name:
            objective = "wfa-calmar"
        sidecar = ""
        if "_metadata" in name:
            sidecar = "metadata"
        elif "_audit_rows" in name:
            sidecar = "audit-rows"
        elif "calendar_signal_audit" in name:
            sidecar = "calendar-signal-audit"
        elif "_equity_curve" in name:
            sidecar = "equity-curve"
        elif "_holdings" in name:
            sidecar = "holdings"
        elif "_rebalance_trades" in name:
            sidecar = "rebalance-trades"
        elif "_rebalance_audit" in name:
            sidecar = "rebalance-audit"
        elif "_audit" in name:
            sidecar = "audit"
        if objective and sidecar:
            return f"{objective}-{sidecar}"
        if objective:
            return objective
        if sidecar:
            return sidecar
        for suffix in [
            "_metrics",
            "_backtests",
        ]:
            if suffix in name:
                return suffix.strip("_").replace("_", "-")
        return path.stem

    def _write_run_snapshot(
        self,
        run_id: str,
        *,
        config_data: Any,
        module: str,
        execution_plan_path: Optional[str],
    ) -> None:
        is_wfa = module_matches(module, VALIDATION_WORKFLOW_CANONICAL)
        frozen = config_data.frozen if is_wfa else None
        if frozen is not None:
            config_data.frozen_execution_configs()
            config_file = frozen.wrapper.path
            raw_config = frozen.wrapper.raw()
        else:
            config_file = Path(config_data.file_path).resolve()
            raw_config = json.loads(config_file.read_text(encoding="utf-8-sig"))
        self.registry.write_snapshot_file(run_id, "run_config.json", raw_config)
        normalized_contract = self._write_normalized_contract_snapshot(
            run_id=run_id,
            module=module,
            raw_config=raw_config,
            config_file=config_file,
            frozen_wfa=frozen,
        )
        if hasattr(config_data, "dataloader_config"):
            self.registry.write_snapshot_file(
                run_id, "dataloader_config.json", config_data.dataloader_config
            )
        if hasattr(config_data, "backtester_config"):
            self.registry.write_snapshot_file(
                run_id, "backtester_config.json", config_data.backtester_config
            )

        strategy_contract = self._resolve_contract_ref(
            getattr(config_data, "backtester_config", {}).get("strategy_contract_path"),
            config_data.file_path,
        )
        feature_contract = self._resolve_contract_ref(
            getattr(config_data, "backtester_config", {}).get("feature_contract_path"),
            config_data.file_path,
        )

        execution_plan_snapshot: Dict[str, Optional[str]] = {"path": None, "hash": None}
        if isinstance(execution_plan_path, str) and execution_plan_path.strip():
            execution_plan_source = Path(execution_plan_path)
            if execution_plan_source.exists():
                target = self.registry.build_run_paths(run_id)[
                    "execution_plan_snapshot"
                ]
                shutil.copy2(execution_plan_source, target)
                execution_plan_snapshot = {
                    "path": str(target),
                    "hash": self._hash_file(target),
                }

        snapshot_payload = {
            "schema_version": "1.0",
            "contract_id": "lo2cin4bt-app-run-snapshot-v1",
            "run_id": run_id,
            "resolved_configs": {
                "run_config": {"config_path": str(config_file)},
                "strategy_run": normalized_contract.get("strategy_run"),
                "wfa_run": normalized_contract.get("wfa_run"),
                "dataloader_config": getattr(config_data, "dataloader_config", {}),
                "backtester_config": getattr(config_data, "backtester_config", {}),
                "metricstracker_config": getattr(
                    config_data, "metricstracker_config", None
                ),
                "statanalyser_config": getattr(
                    config_data, "statanalyser_config", None
                ),
                "wfa_config": getattr(config_data, "wfa_config", None),
            },
            "contract_refs": {
                "strategy_contract": strategy_contract,
                "feature_contract": feature_contract,
            },
            "execution_plan": normalized_contract.get("execution_plan")
            or execution_plan_snapshot,
            "app_runtime": {
                "app_version": "v1-foundation-review",
                "server_mode": "browser_first",
                "registry_mode": "new_results_only",
                "entry_thread": None,
                "python_version": None,
                "module": module,
            },
        }
        if frozen is not None:
            snapshot_payload["resolved_configs"]["run_config"]["frozen_wfa"] = config_data.config_fingerprints()
        self.registry.write_snapshot_file(run_id, "run_snapshot.json", snapshot_payload)

    def _verify_wfa_snapshot(self, run_id: str, config_data: Any) -> None:
        from validation_workflow.ConfigLoader_validation_workflow import config_bytes

        paths = self.registry.resolve_run_paths(run_id)
        folder = paths["snapshot_dir"]
        frozen = config_data.frozen
        execution = config_data.frozen_execution_configs()
        expected = {
            "run_config.json": frozen.wrapper.raw(),
            "wfa_run.json": frozen.wrapper.normalized(),
            "strategy_run.json": frozen.strategy.normalized(),
            "dataloader_config.json": execution["dataloader_config"],
            "backtester_config.json": execution["backtester_config"],
            # This plan describes the original strategy, not its WFA projection.
            "execution_plan.json": plan_strategy_execution(frozen.strategy.normalized()),
        }
        try:
            for name, content in expected.items():
                saved = self._load_json_config(folder / name)
                if config_bytes(saved) != config_bytes(content):
                    raise ValueError(name)
            saved_snapshot = self._load_json_config(folder / "run_snapshot.json")
            resolved = saved_snapshot["resolved_configs"]
            if saved_snapshot["run_id"] != run_id or config_bytes({
                key: resolved[key] for key in execution
            }) != config_bytes(execution):
                raise ValueError("run_snapshot.json execution config")
            expected_run_ref = {
                "config_path": str(frozen.wrapper.path),
                "frozen_wfa": config_data.config_fingerprints(),
            }
            if resolved["run_config"] != expected_run_ref:
                raise ValueError("run_snapshot.json frozen input fingerprints")
            if resolved["strategy_run"]["config_path"] != str(folder / "strategy_run.json"):
                raise ValueError("run_snapshot.json strategy reference")
            if resolved["wfa_run"]["config_path"] != str(folder / "wfa_run.json"):
                raise ValueError("run_snapshot.json WFA reference")
        except (KeyError, OSError, TypeError, ValueError) as exc:
            raise ValueError(f"wfa_frozen_config_mismatch: {exc}") from exc

    def _write_normalized_contract_snapshot(
        self,
        *,
        run_id: str,
        module: str,
        raw_config: Dict[str, Any],
        config_file: Path,
        frozen_wfa=None,
    ) -> Dict[str, Any]:
        result: Dict[str, Any] = {
            "strategy_run": None,
            "wfa_run": None,
            "execution_plan": None,
        }
        if module_matches(module, VALIDATION_WORKFLOW_CANONICAL):
            if frozen_wfa is None:
                raise ValueError("WFA snapshot requires frozen config")
            wfa_path = self.registry.write_snapshot_file(
                run_id, "wfa_run.json", frozen_wfa.wrapper.normalized()
            )
            result["wfa_run"] = {
                "config_path": str(wfa_path),
                "schema_version": "wfa_run",
            }
            strategy_contract = frozen_wfa.strategy.normalized()
        else:
            strategy_contract = normalize_strategy_run_config(
                raw_config,
                source_path=config_file,
                repo_root=self.repo_root,
            )
        strategy_path = self.registry.write_snapshot_file(run_id, "strategy_run.json", strategy_contract)
        result["strategy_run"] = {
            "config_path": str(strategy_path),
            "schema_version": "strategy_run",
        }
        if frozen_wfa is not None:
            result["strategy_run"]["source"] = "workflow_strategy_run_path"
        plan_path = self.registry.write_snapshot_file(
            run_id, "execution_plan.json", plan_strategy_execution(strategy_contract),
        )
        result["execution_plan"] = {
            "path": str(plan_path),
            "schema_version": "execution_plan.v1",
        }
        return result

    def _write_backtest_result_index(
        self,
        run_id: str,
        backtest_results: Dict[str, Any],
    ) -> None:
        rows: List[Dict[str, Any]] = []
        for item in backtest_results.get("results", []):
            params = item.get("params", {}) if isinstance(item, dict) else {}
            backtest_id = validate_canonical_candidate_id(
                item.get("Backtest_id") if isinstance(item, dict) else ""
            )
            strategy_id = validate_canonical_candidate_id(
                item.get("strategy_id") if isinstance(item, dict) else ""
            )
            if backtest_id != strategy_id:
                raise ValueError(
                    "Backtest result index strategy_id does not match Backtest_id"
                )
            rows.append(
                {
                    "backtest_id": backtest_id,
                    "strategy_id": strategy_id,
                    "strategy_display_label": self._build_strategy_display_label(
                        semantic_combo=dict(params.get("semantic_combo", {}) or {}),
                        semantic_run_label=params.get("semantic_run_label"),
                        strategy_id=strategy_id,
                        backtest_id=backtest_id,
                    ),
                    "predictor": params.get("predictor"),
                    "semantic_fields": list(params.get("semantic_fields", []) or []),
                    "semantic_combo": dict(params.get("semantic_combo", {}) or {}),
                    "semantic_run_label": params.get("semantic_run_label"),
                    "signal_kernel_backend": params.get("signal_kernel_backend"),
                    "execution_backend": params.get("execution_backend"),
                    "strategy_contract_path": params.get("strategy_contract_path"),
                    "feature_contract_path": params.get("feature_contract_path"),
                    "feature_contract_hash": params.get("feature_contract_hash"),
                    "execution_plan_hash": params.get("execution_plan_hash"),
                    "source_audit_id": params.get("source_audit_id"),
                    **({"result_type": item["result_type"]} if item.get("result_type") else {}),
                }
            )
        for item in backtest_results.get("portfolio_results", []) or []:
            config = getattr(item, "config", {}) if item is not None else {}
            if not isinstance(config, dict):
                config = {}
            params = (
                config.get("resolved_params", {})
                if isinstance(config.get("resolved_params"), dict)
                else {}
            )
            backtest_id = validate_canonical_candidate_id(
                getattr(item, "strategy_id", "")
            )
            if str(config.get("strategy_id") or "") != backtest_id:
                raise ValueError(
                    "Portfolio result Python strategy_id does not match result config"
                )
            semantic_combo = {str(key): value for key, value in params.items()}
            rows.append(
                {
                    "backtest_id": backtest_id,
                    "strategy_id": backtest_id,
                    "strategy_display_label": self._build_strategy_display_label(
                        semantic_combo=semantic_combo,
                        semantic_run_label=None,
                        strategy_id=backtest_id,
                        backtest_id=backtest_id,
                    ),
                    "predictor": None,
                    "semantic_fields": list(semantic_combo.keys()),
                    "semantic_combo": semantic_combo,
                    "semantic_run_label": None,
                    "signal_kernel_backend": None,
                    "execution_backend": "portfolio_accounting",
                    "strategy_contract_path": None,
                    "feature_contract_path": None,
                    "feature_contract_hash": None,
                    "execution_plan_hash": None,
                    "source_audit_id": None,
                    "result_type": "portfolio",
                }
            )
        for child in backtest_results.get("cash_matrix_results") or [backtest_results]:
            cash_result = child.get("cash_ledger_result")
            if isinstance(cash_result, CashLedgerOnlyResult):
                valuation_result = child.get("cash_valuation_result")
                candidate_id = validate_canonical_candidate_id(cash_result.strategy_id)
                row = {
                        "backtest_id": candidate_id,
                        "strategy_id": candidate_id,
                        "strategy_display_label": candidate_id,
                        "predictor": None,
                        "semantic_fields": [],
                        "semantic_combo": {},
                        "semantic_run_label": None,
                        "signal_kernel_backend": None,
                        "execution_backend": "rust_cash_ledger",
                        "strategy_contract_path": None,
                        "feature_contract_path": None,
                        "feature_contract_hash": None,
                        "execution_plan_hash": None,
                        "source_audit_id": None,
                        "result_type": "cash_ledger_only",
                        "performance_claims": False,
                    }
                if (
                    isinstance(valuation_result, CashValuationResult)
                    and valuation_result.strategy_id == candidate_id
                ):
                    row["cash_valuation"] = {
                        "schema_version": valuation_result.schema_version,
                        "result_type": valuation_result.result_type,
                        "candidate_id": valuation_result.strategy_id,
                        "request_id": valuation_result.request_id,
                        "request_hash": valuation_result.request_hash,
                        "source_bundle_id": valuation_result.source_bundle_id,
                        "source_content_hash": valuation_result.source_content_hash,
                        "currency": valuation_result.currency,
                        "valuation_model_id": valuation_result.valuation_model_id,
                        "nav_status": valuation_result.nav_status,
                        "series_complete": valuation_result.series_complete,
                        "expected_mark_count": valuation_result.expected_mark_count,
                        "observed_mark_count": valuation_result.observed_mark_count,
                        "window_start": valuation_result.window_start,
                        "window_end": valuation_result.window_end,
                        "final_nav_atoms": valuation_result.final_nav_atoms,
                        "terminal_position_open": valuation_result.terminal_position_open,
                        "terminal_liquidation": False,
                        "performance_claims": False,
                        "total_return_status": "unavailable",
                        "unavailable_reason": valuation_result.unavailable_reason,
                    }
                rows.append(row)
        payload = {
            "schema_version": "1.0",
            "contract_id": "lo2cin4bt-app-backtest-result-index-v1",
            "run_id": run_id,
            "requested_engine_mode": backtest_results.get("requested_engine_mode"),
            "resolved_engine_mode": backtest_results.get("resolved_engine_mode"),
            "strategy_mode": backtest_results.get("strategy_mode"),
            "execution_plan_path": backtest_results.get("execution_plan_path"),
            "field_symbol_table": list(
                backtest_results.get("field_symbol_table", []) or []
            ),
            "backtests": rows,
        }
        for child in backtest_results.get("cash_matrix_results") or [backtest_results]:
            cash_result = child.get("cash_ledger_result")
            valuation_result = child.get("cash_valuation_result")
            if isinstance(cash_result, CashLedgerOnlyResult) and isinstance(
                valuation_result, CashValuationResult
            ):
                if (
                    valuation_result.strategy_id != cash_result.strategy_id
                    or valuation_result.request_id != cash_result.request_id
                    or valuation_result.request_hash != cash_result.request_hash
                    or valuation_result.source_bundle_id != cash_result.source_bundle_id
                    or valuation_result.source_content_hash != cash_result.source_content_hash
                ):
                    raise ValueError("cash valuation artifact identity differs from its ledger")
                child["cash_valuation_artifacts"] = (
                    self._write_cash_valuation_summary_artifacts(
                        run_id, valuation_result,
                        self._cash_no_trade_attestation(run_id, child),
                        cash_result.realized_pnl_atoms,
                        candidate_scoped=bool(backtest_results.get("cash_matrix_results")),
                    )
                )
        if backtest_results.get("execution_counts"):
            payload["execution_counts"]=backtest_results["execution_counts"]
        self.registry.write_snapshot_file(run_id, "backtest_result_index.json", payload)
        if backtest_results.get("cash_matrix_results"):
            self._write_cash_canonical_bundle(run_id, backtest_results)

    @staticmethod
    def _cash_no_trade_attestation(run_id: str, results: Dict[str, Any]) -> Dict[str, Any] | None:
        """Carry only the runtime-validated, result-bound no-entry proof into the package."""
        ledger = results.get("cash_ledger_result")
        if not isinstance(ledger, CashLedgerOnlyResult) or ledger.status != "no_trade" or ledger.schema_version == "cash_ledger_result.v2":
            return None
        result = results["cash_valuation_result"]
        validation = results.get("cash_valuation_validation") or {}
        expected = {
            "schema_version": "cash_no_trade_attestation.v1",
            "capability": "cash_quantity_execution.v3",
            "target_weight": 1,
            "reason": "no_entry_signal",
            "starting_cash_atoms": ledger.starting_cash_atoms,
            "financial_event_count": "0",
        }
        identities = {
            "run_id": run_id, "candidate_id": result.strategy_id,
            **{key: getattr(result, key) for key in (
                "request_id", "request_hash", "source_bundle_id", "source_content_hash",
                "window_start", "window_end",
            )},
        }
        series = result.artifacts["valuation_series"]
        refs = validation.get("artifacts", [])
        if ledger.artifacts:
            proof = validation.get("full_no_trade_ledger_validation") or {}
            proof_refs = {item.get("artifact_type"): item for item in proof.get("artifacts", [])}
            required = {
                "financial_events": "cash_financial_events.v1",
                "fill_lineage": "cash_fill_lineage.v1",
                "execution_projection": "cash_execution_projection.v1",
            }
            if (
                validation.get("schema_version") != "cash_valuation_validation.v1"
                or validation.get("status") != "valid"
                or validation.get("no_trade_attestation") is not None
                or any(validation.get(key) != value for key, value in identities.items())
                or proof.get("schema_version") != "cash_ledger_validation.v1"
                or proof.get("status") != "valid"
                or proof.get("cash_ledger_status") != "no_trade"
                or any(proof.get(key) != identities[key] for key in ("run_id", "candidate_id", "source_bundle_id", "source_content_hash"))
                or any(
                    not isinstance(ledger.artifacts.get(key), dict)
                    or not isinstance(proof_refs.get(kind), dict)
                    or any(str(proof_refs[kind].get(field)) != str(ledger.artifacts[key].get(field)) for field in ("path", "sha256", "row_count"))
                    for key, kind in required.items()
                )
                or ledger.cash_atoms != ledger.starting_cash_atoms
                or result.final_nav_atoms != ledger.starting_cash_atoms
                or len(refs) != 2
                or refs[0].get("sha256") != series["sha256"]
                or refs[1].get("sha256") != series["manifest_sha256"]
            ):
                raise ValueError("no-trade valuation requires its validated request-bound ledger")
            return None
        if (
            validation.get("schema_version") != "cash_valuation_validation.v1"
            or validation.get("status") != "valid"
            or validation.get("no_trade_attestation") != expected
            or any(validation.get(key) != value for key, value in identities.items())
            or ledger.artifacts or ledger.cash_atoms != ledger.starting_cash_atoms
            or result.final_nav_atoms != ledger.starting_cash_atoms
            or len(refs) != 2
            or refs[0].get("sha256") != series["sha256"]
            or refs[1].get("sha256") != series["manifest_sha256"]
        ):
            raise ValueError("no-trade valuation requires its validated request-bound attestation")
        return expected

    @staticmethod
    def _cash_valuation_summary_payload(
        result: CashValuationResult,
        no_trade_attestation: Dict[str, Any] | None = None,
        realized_pnl_atoms: str | None = None,
    ) -> Dict[str, Any]:
        series = result.artifacts["valuation_series"]
        return {
            "schema_version": "cash_valuation_result.v1",
            "result_type": "cash_valuation",
            **({"no_trade_attestation": no_trade_attestation} if no_trade_attestation else {}),
            **({"realized_pnl_atoms": realized_pnl_atoms} if realized_pnl_atoms is not None else {}),
            "candidate_id": result.strategy_id,
            "request_id": result.request_id,
            "request_hash": result.request_hash,
            "source_bundle_id": result.source_bundle_id,
            "source_content_hash": result.source_content_hash,
            "currency": result.currency,
            "valuation_model_id": result.valuation_model_id,
            "nav_status": result.nav_status,
            "series_complete": result.series_complete,
            "expected_mark_count": result.expected_mark_count,
            "observed_mark_count": result.observed_mark_count,
            "window_start": result.window_start,
            "window_end": result.window_end,
            "final_nav_atoms": result.final_nav_atoms,
            "terminal_position_open": result.terminal_position_open,
            "terminal_liquidation": False,
            "performance_claims": False,
            "total_return_status": "unavailable",
            "unavailable_reason": result.unavailable_reason,
            "artifacts": {
                "valuation_series": {
                    "schema_version": series["schema_version"],
                    "sha256": series["sha256"],
                    "manifest_sha256": series["manifest_sha256"],
                    "row_count": series["row_count"],
                }
            },
        }

    @staticmethod
    def _cash_valuation_summary_manifest(
        run_id: str, result: CashValuationResult, summary_bytes: bytes
    ) -> Dict[str, Any]:
        return {
            "schema_version": "cash_valuation_result_manifest.v1",
            "run_id": run_id,
            "candidate_id": result.strategy_id,
            "request_id": result.request_id,
            "request_hash": result.request_hash,
            "source_bundle_id": result.source_bundle_id,
            "source_content_hash": result.source_content_hash,
            "currency": result.currency,
            "valuation_model_id": result.valuation_model_id,
            "nav_status": result.nav_status,
            "series_complete": result.series_complete,
            "expected_mark_count": result.expected_mark_count,
            "observed_mark_count": result.observed_mark_count,
            "window_start": result.window_start,
            "window_end": result.window_end,
            "final_nav_atoms": result.final_nav_atoms,
            "unavailable_reason": result.unavailable_reason,
            "terminal_liquidation": False,
            "performance_claims": False,
            "total_return_status": "unavailable",
            "summary_sha256": "sha256:" + hashlib.sha256(summary_bytes).hexdigest(),
            "summary_size_bytes": len(summary_bytes),
            "valuation_series_sha256": result.artifacts["valuation_series"]["sha256"],
            "valuation_series_manifest_sha256": result.artifacts["valuation_series"]["manifest_sha256"],
        }

    def _write_cash_valuation_summary_artifacts(
        self, run_id: str, result: CashValuationResult,
        no_trade_attestation: Dict[str, Any] | None = None,
        realized_pnl_atoms: str | None = None,
        *, candidate_scoped: bool = False,
    ) -> Dict[str, str]:
        """Write create-only summary bytes and a provenance/hash manifest."""

        if (
            result.schema_version != "cash_valuation_result.v1"
            or result.result_type != "cash_valuation"
            or result.performance_claims is not False
            or result.total_return_status != "unavailable"
            or result.terminal_liquidation is not False
        ):
            raise ValueError("cash valuation summary is not a valid fail-closed result")
        try:
            expected_count = int(result.expected_mark_count)
            observed_count = int(result.observed_mark_count)
        except (TypeError, ValueError) as exc:
            raise ValueError("cash valuation summary mark counts are invalid") from exc
        if (
            expected_count < 0
            or observed_count < 0
            or observed_count > expected_count
            or result.nav_status not in {"available", "unavailable"}
        ):
            raise ValueError("cash valuation summary availability is invalid")
        if result.nav_status == "available":
            if (
                not result.series_complete
                or expected_count == 0
                or observed_count != expected_count
                or result.final_nav_atoms is None
                or result.unavailable_reason is not None
            ):
                raise ValueError("available cash valuation summary is incomplete")
        elif (
            result.series_complete
            or result.final_nav_atoms is not None
            or not result.unavailable_reason
        ):
            raise ValueError("unavailable cash valuation summary must omit final NAV")
        summary = self._cash_valuation_summary_payload(result, no_trade_attestation, realized_pnl_atoms)
        summary_bytes = json.dumps(
            summary, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        ).encode("utf-8")
        snapshot = self.registry.build_run_paths(run_id)["snapshot_dir"]
        artifact_dir = snapshot / "managed_artifacts" / "cash"
        if candidate_scoped:
            from utils.filename_utils import artifact_run_id_from_canonical_id
            artifact_dir /= artifact_run_id_from_canonical_id(result.strategy_id)
        Path(io_path(artifact_dir)).mkdir(parents=True, exist_ok=True)
        summary_path = artifact_dir / "cash_valuation_result.v1.json"
        manifest_path = artifact_dir / "cash_valuation_result.v1.manifest.json"
        manifest = self._cash_valuation_summary_manifest(run_id, result, summary_bytes)
        manifest_bytes = json.dumps(
            manifest, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        ).encode("utf-8")
        # Exclusive creation avoids replacing prior dirty or committed bytes.
        with Path(io_path(summary_path)).open("xb") as handle:
            handle.write(summary_bytes)
        with Path(io_path(manifest_path)).open("xb") as handle:
            handle.write(manifest_bytes)
        return {"summary_path": str(summary_path), "manifest_path": str(manifest_path)}

    def _build_artifact_manifest(
        self,
        run_id: str,
        artifacts: List[Path],
    ) -> Dict[str, Any]:
        rows = []
        for path in artifacts:
            artifact_type, required_pages, optional = self._classify_artifact(path)
            if not artifact_type:
                continue
            rows.append(
                {
                    "artifact_type": artifact_type,
                    "path": str(path),
                    "required_by_pages": required_pages,
                    "status": "ready",
                    "generated_at": self._now_iso(),
                    "content_contract": self._content_contract_for_artifact(
                        artifact_type
                    ),
                    "source_stage": self._source_stage_for_artifact(artifact_type),
                    "optional": optional,
                    "notes": None,
                }
            )
        return {
            "schema_version": "1.0",
            "contract_id": "lo2cin4bt-app-artifact-manifest-v1",
            "run_id": run_id,
            "artifacts": rows,
        }

    def _publish_result_package(
        self,
        *,
        run_id: str,
        workflow: str,
        artifacts: List[Path],
        backtest_results: Dict[str, Any],
        artifact_manifest: Dict[str, Any],
        stage_only: bool = False,
    ):
        """Build one bounded locator after every output has been closed."""

        candidates: List[Dict[str, str]] = []
        seen: set[str] = set()

        def add_candidate(value: Any) -> None:
            candidate_id = str(value or "").strip()
            if not candidate_id or candidate_id in seen:
                return
            seen.add(candidate_id)
            candidates.append({"candidate_id": candidate_id})

        for item in backtest_results.get("results", []) or []:
            if isinstance(item, dict):
                add_candidate(item.get("Backtest_id") or item.get("backtest_id"))
        for item in backtest_results.get("portfolio_results", []) or []:
            add_candidate(getattr(item, "strategy_id", None))
        for child in backtest_results.get("cash_matrix_results") or [backtest_results]:
            cash_result = child.get("cash_ledger_result")
            if isinstance(cash_result, CashLedgerOnlyResult):
                add_candidate(cash_result.strategy_id)
            valuation_result = child.get("cash_valuation_result")
            if isinstance(valuation_result, CashValuationResult):
                if not isinstance(cash_result, CashLedgerOnlyResult) or (
                    valuation_result.strategy_id != cash_result.strategy_id
                    or valuation_result.request_id != cash_result.request_id
                    or valuation_result.request_hash != cash_result.request_hash
                    or valuation_result.source_bundle_id != cash_result.source_bundle_id
                    or valuation_result.source_content_hash != cash_result.source_content_hash
                ):
                    raise ValueError("cash valuation package identity differs from its ledger")
                add_candidate(valuation_result.strategy_id)
        matrix = backtest_results.get("portfolio_matrix_summary")
        if isinstance(matrix, dict):
            for item in matrix.get("rows", []) or []:
                if isinstance(item, dict):
                    add_candidate(item.get("backtest_id") or item.get("strategy_id"))
        wfa_results = backtest_results.get("results_by_objective")
        if isinstance(wfa_results, dict):
            for rows in wfa_results.values():
                for item in rows if isinstance(rows, list) else []:
                    if isinstance(item, dict):
                        add_candidate(
                            item.get("candidate_id")
                            or item.get("backtest_id")
                            or item.get("strategy_id")
                        )
        if not candidates:
            add_candidate(run_id)

        package_specs: List[Dict[str, Any]] = []
        all_paths = list(artifacts)
        candidate_by_path: Dict[Path, str] = {}
        artifact_type_by_path: Dict[Path, str] = {}
        for child in backtest_results.get("cash_matrix_results") or [backtest_results]:
            cash_result = child.get("cash_ledger_result")
            valuation_result = child.get("cash_valuation_result")
            if isinstance(cash_result, CashLedgerOnlyResult):
                for key, artifact_type in (
                    ("financial_events", "cash_financial_events.v1"),
                    ("fill_lineage", "cash_fill_lineage.v1"),
                    ("execution_projection", "cash_execution_projection.v1"),
                ):
                    ref = cash_result.artifacts.get(key)
                    if not isinstance(ref, dict):
                        continue
                    artifact_fields = [("path", artifact_type)]
                    if key in {"fill_lineage", "execution_projection"}:
                        artifact_fields.append(("manifest_path", artifact_type.removesuffix('.v1') + '_manifest.v1'))
                    for field, explicit_type in artifact_fields:
                        value = ref.get(field)
                        if value:
                            resolved = Path(str(value)).resolve()
                            all_paths.append(resolved)
                            candidate_by_path[resolved] = cash_result.strategy_id
                            artifact_type_by_path[resolved] = explicit_type
            if isinstance(valuation_result, CashValuationResult):
                ref = valuation_result.artifacts["valuation_series"]
                for field, explicit_type in (
                    ("path", "cash_valuation_series.v1"),
                    ("manifest_path", "cash_valuation_series_manifest.v1"),
                ):
                    resolved = Path(str(ref[field])).resolve()
                    all_paths.append(resolved)
                    candidate_by_path[resolved] = valuation_result.strategy_id
                    artifact_type_by_path[resolved] = explicit_type
                summary_refs = child.get("cash_valuation_artifacts")
                if not isinstance(summary_refs, dict):
                    raise ValueError("cash valuation summary artifact is missing")
                summary_path = Path(str(summary_refs.get("summary_path") or "")).resolve()
                summary_manifest_path = Path(
                    str(summary_refs.get("manifest_path") or "")
                ).resolve()
                managed_cash = (
                    self.registry.resolve_run_paths(run_id)["snapshot_dir"]
                    / "managed_artifacts"
                    / "cash"
                ).resolve()
                if backtest_results.get("cash_matrix_results"):
                    from utils.filename_utils import artifact_run_id_from_canonical_id
                    managed_cash /= artifact_run_id_from_canonical_id(valuation_result.strategy_id)
                expected_summary_path = managed_cash / "cash_valuation_result.v1.json"
                expected_summary_manifest_path = (
                    managed_cash / "cash_valuation_result.v1.manifest.json"
                )
                if (
                    summary_path != expected_summary_path
                    or summary_manifest_path != expected_summary_manifest_path
                ):
                    raise ValueError("cash valuation summary artifact path differs")
                expected_summary = self._cash_valuation_summary_payload(
                    valuation_result, self._cash_no_trade_attestation(run_id, child),
                    cash_result.realized_pnl_atoms,
                )
                expected_summary_bytes = json.dumps(
                    expected_summary,
                    ensure_ascii=False,
                    sort_keys=True,
                    separators=(",", ":"),
                ).encode("utf-8")
                expected_summary_manifest = self._cash_valuation_summary_manifest(
                    run_id, valuation_result, expected_summary_bytes
                )
                expected_summary_manifest_bytes = json.dumps(
                    expected_summary_manifest,
                    ensure_ascii=False,
                    sort_keys=True,
                    separators=(",", ":"),
                ).encode("utf-8")
                try:
                    actual_summary_bytes = Path(io_path(summary_path)).read_bytes()
                    actual_summary_manifest_bytes = Path(io_path(summary_manifest_path)).read_bytes()
                except OSError as exc:
                    raise ValueError("cash valuation summary artifact is unavailable") from exc
                if actual_summary_bytes != expected_summary_bytes:
                    raise ValueError("cash valuation summary bytes or candidate identity differ")
                if actual_summary_manifest_bytes != expected_summary_manifest_bytes:
                    raise ValueError("cash valuation summary manifest bytes or identity differ")
                for path, explicit_type in (
                    (summary_path, "cash_valuation_result.v1"),
                    (summary_manifest_path, "cash_valuation_result_manifest.v1"),
                ):
                    all_paths.append(path)
                    candidate_by_path[path] = valuation_result.strategy_id
                    artifact_type_by_path[path] = explicit_type
            elif child.get("cash_valuation_artifacts"):
                raise ValueError("cash valuation artifacts have no typed result")
        if isinstance(matrix, dict):
            shared = matrix.get("shared_artifact_metadata")
            if isinstance(shared, dict):
                if shared.get("schema_version") == "shared_matrix_artifact_metadata.v2":
                    managed_root = (
                        self.registry.resolve_run_paths(run_id)["snapshot_dir"]
                        / "managed_artifacts"
                    ).resolve()
                    indexed = load_candidate_detail_index(
                        shared,
                        managed_root=managed_root,
                    )
                    for values in indexed.get("table_paths", {}).values():
                        for value in values if isinstance(values, list) else [values]:
                            if value:
                                all_paths.append(Path(str(value)))
                for key in ("locator_path", "index_path", "canonical_metrics_path"):
                    if shared.get(key):
                        all_paths.append(Path(str(shared[key])))
                for values in (shared.get("table_paths") or {}).values():
                    for value in values if isinstance(values, list) else [values]:
                        if value:
                            all_paths.append(Path(str(value)))
                for candidate_key, candidate_ref in (
                    shared.get("candidate_refs") or {}
                ).items():
                    if not isinstance(candidate_ref, dict):
                        continue
                    for table_name, table_ref in (
                        candidate_ref.get("tables") or {}
                    ).items():
                        refs = table_ref if isinstance(table_ref, list) else [table_ref]
                        for ref in refs:
                            value = ref.get("path") if isinstance(ref, dict) else ref
                            if value:
                                resolved = Path(str(value)).resolve()
                                all_paths.append(resolved)
                                candidate_by_path[resolved] = str(candidate_key)
                                safe_table = re.sub(
                                    r"[^a-z0-9_]+", "_", str(table_name).lower()
                                ).strip("_")
                                artifact_type_by_path[resolved] = (
                                    "portfolio_rebalance_trades_parquet"
                                    if safe_table == "rebalance_trades"
                                    else (
                                        f"candidate_{safe_table}_"
                                        f"{resolved.suffix.lower().lstrip('.')}"
                                    )
                                )
        if "perpetual_backtest_result" in backtest_results or "perpetual_backtest_results" in backtest_results:
            from backtester.PerpetualResult_backtester import publication_artifacts, publication_contexts
            managed_root = (self.registry.resolve_run_paths(run_id)["snapshot_dir"] / "managed_artifacts").resolve()
            contexts = publication_contexts(backtest_results, managed_root)
            if {item["candidate_id"] for item in candidates} != {result["candidate_id"] for result,_,_ in contexts}:
                raise ValueError("perpetual_result: published candidate identity differs")
            for result,report,owner_root in contexts:
                candidate_id, refs = publication_artifacts(result, report, owner_root)
                for path, explicit_type in refs.items():
                    all_paths.append(path)
                    candidate_by_path[path] = candidate_id
                    artifact_type_by_path[path] = explicit_type
        replay = backtest_results.get("replay_inputs")
        if isinstance(replay, dict):
            request_path = Path(replay["request_collection_path"]).resolve()
            all_paths.append(request_path)
            artifact_type_by_path[request_path] = "engine_request_collection.v2"
        for item in artifact_manifest.get("artifacts", []):
            if isinstance(item, dict) and item.get("path"):
                all_paths.append(Path(str(item["path"])))
        shared_series_dir = self.registry.resolve_run_paths(run_id)["shared_series_dir"]
        if shared_series_dir.is_dir():
            all_paths.extend(shared_series_dir.rglob("*.json"))
        seen_paths: set[str] = set()
        store = ResultPackageStore(self.registry.app_paths["root"])
        for path in all_paths:
            resolved = Path(path).resolve()
            key = str(resolved)
            if key in seen_paths or not io_is_file(resolved):
                continue
            seen_paths.add(key)
            artifact_type, _, _ = self._classify_artifact(resolved)
            artifact_type = artifact_type_by_path.get(
                resolved, artifact_type or "managed_artifact"
            )
            try:
                resolved.relative_to(shared_series_dir.resolve())
                artifact_type = "chart_shared_series_json"
            except ValueError:
                pass
            candidate_id = candidate_by_path.get(resolved)
            if resolved.name.startswith("backtest_detail_") and resolved.suffix.lower() == ".json":
                artifact_type = "backtest_detail_bundle_json"
                token = resolved.stem[len("backtest_detail_") :]
                matches = [
                    item["candidate_id"]
                    for item in candidates
                    if re.sub(r"[^A-Za-z0-9._-]+", "_", item["candidate_id"]).strip("._-")
                    == token
                ]
                if len(matches) == 1:
                    candidate_id = matches[0]
                elif len(candidates) == 1:
                    candidate_id = candidates[0]["candidate_id"]
            schema_version = self._result_artifact_schema(resolved, artifact_type)
            row_count = store.count_rows(resolved)
            package_specs.append(
                {
                    "path": resolved,
                    "artifact_type": artifact_type,
                    "schema_version": schema_version,
                    "row_count": int(row_count if row_count is not None else 1),
                    **({"candidate_id": candidate_id} if candidate_id else {}),
                }
            )
        publish = store.prepare_publication if stage_only else self.registry.publish_result_package
        return publish(
            run_id=run_id,
            workflow=workflow,
            candidates=candidates,
            artifacts=package_specs,
        )

    @staticmethod
    def _result_artifact_schema(path: Path, fallback: str) -> str:
        if fallback == "cash_valuation_series_manifest.v1":
            return fallback
        if path.suffix.lower() == ".json":
            try:
                payload = json.loads(io_read_text(path, encoding="utf-8-sig"))
            except (OSError, UnicodeError, json.JSONDecodeError):
                return fallback
            if isinstance(payload, dict) and isinstance(payload.get("schema_version"), str):
                return payload["schema_version"]
        return fallback

    def _classify_artifact(
        self,
        path: Path,
    ) -> tuple[Optional[str], List[str], bool]:
        if "benchmark_accounts" in path.parts:
            return "tradable_benchmark_account_file.v1", [], True
        name = path.name.lower()
        parent = path.parent.name.lower()
        perpetual_types = {
            "perpetual_account_history.parquet": "perpetual_account_history.v1",
            "perpetual_fills.parquet": "perpetual_fills.v1",
            "perpetual_valuation_series.parquet": "perpetual_valuation_series.v1",
            "perpetual_backtest_result.v1.json": "perpetual_backtest_result.v1",
        }
        if name in perpetual_types:
            return perpetual_types[name], ["backtest_explorer"], False
        if name == "cash_financial_events.v1.parquet":
            return "cash_financial_events.v1", ["backtest_explorer"], False
        if name == "cash_fill_lineage.v1.parquet":
            return "cash_fill_lineage.v1", ["backtest_explorer"], False
        if name == "cash_fill_lineage.v1.manifest.json":
            return "cash_fill_lineage_manifest.v1", ["backtest_explorer"], False
        if name == "cash_valuation_series.v1.parquet":
            return "cash_valuation_series.v1", ["backtest_explorer"], False
        if name == "cash_valuation_series.v1.manifest.json":
            return "cash_valuation_series_manifest.v1", ["backtest_explorer"], False
        if name == "cash_valuation_result.v1.json":
            return "cash_valuation_result.v1", ["backtest_explorer"], False
        if name == "cash_valuation_result.v1.manifest.json":
            return "cash_valuation_result_manifest.v1", ["backtest_explorer"], False
        if name == "data_lineage_manifest.json":
            return "data_lineage_manifest_json", ["results_library"], True
        if name == "canonical_result_bundle.json":
            return (
                "canonical_result_bundle_json",
                ["metrics_explorer", "results_library"],
                False,
            )
        if (
            name == "portfolio_matrix_summary.json"
            or "_portfolio-matrix-summary" in name
            or "_portfolio_matrix_summary" in name
        ):
            return (
                "portfolio_matrix_summary_json",
                ["metrics_explorer", "results_library"],
                True,
            )
        if (
            name == "execution_equity_curve.parquet"
            or name.endswith("_execution_equity_curve.parquet")
            or "_portfolio-execution-equity_" in name
        ):
            return (
                "portfolio_execution_equity_curve_parquet",
                ["metrics_explorer", "results_library"],
                False,
            )
        if name == "equity_curve.parquet" or name.endswith("_equity_curve.parquet") or "_portfolio-equity_" in name:
            return (
                "portfolio_equity_curve_parquet",
                ["metrics_explorer", "results_library"],
                False,
            )
        if name == "holdings.parquet" or name.endswith("_holdings.parquet") or "_portfolio-holdings_" in name:
            return "portfolio_holdings_parquet", ["metrics_explorer"], False
        if (
            name == "rebalance_audit.parquet"
            or name.endswith("_rebalance_audit.parquet")
            or "_portfolio-rebalance-audit_" in name
        ):
            return "portfolio_rebalance_audit_parquet", ["metrics_explorer"], False
        if (
            name == "rebalance_trades.parquet"
            or name.endswith("_rebalance_trades.parquet")
            or "_portfolio-rebalance-trades_" in name
            or "_rebalance-trades_" in name
        ):
            return "portfolio_rebalance_trades_parquet", ["metrics_explorer"], False
        if "_run_validation_report" in name or "_portfolio-run-validation_" in name:
            return (
                "portfolio_run_validation_json",
                ["metrics_explorer", "results_library"],
                False,
            )
        if (
            name.endswith("_metadata.json") or "_portfolio-metadata_" in name
        ) and parent == "portfolio":
            return (
                "portfolio_metadata_json",
                ["metrics_explorer", "results_library"],
                False,
            )
        if parent == "backtester":
            if ("audit" in name or "metadata" in name) and name.endswith(".parquet"):
                return "audit_sidecar", ["backtest_explorer"], True
            if ("audit" in name or "metadata" in name) and name.endswith(".json"):
                return "audit_sidecar", ["backtest_explorer", "results_library"], True
            if name.endswith(".parquet"):
                return (
                    "backtester_parquet",
                    ["backtest_explorer", "results_library"],
                    False,
                )
            if name.endswith(".csv"):
                return "backtester_csv", ["backtest_explorer"], True
            if name.endswith(".xlsx"):
                return "backtester_excel", ["backtest_explorer"], True
        if parent == "metricstracker":
            if "_metrics" in name and name.endswith(".parquet"):
                return "metricstracker_parquet", ["metrics_explorer"], False
            if "metadata" in name and name.endswith(".json"):
                return (
                    "metricstracker_metadata",
                    ["metrics_explorer", "backtest_explorer"],
                    True,
                )
        if parent == VALIDATION_WORKFLOW_CANONICAL:
            if (
                ("metadata" in name and name.endswith(".json"))
                or ("audit" in name and name.endswith(".json"))
                or ("audit" in name and name.endswith(".parquet"))
            ):
                return "audit_sidecar", ["wfa_studio", "results_library"], True
            if (
                "candidate_diagnostics" in name or "candidate-diagnostics" in name
            ) and name.endswith(".parquet"):
                return "wfa_candidate_diagnostics_parquet", ["wfa_studio"], True
            if (
                "candidate_diagnostics" in name or "candidate-diagnostics" in name
            ) and name.endswith(".csv"):
                return "wfa_candidate_diagnostics_csv", ["wfa_studio"], True
            if ("_ranking_" in name or "_ranking-" in name) and name.endswith(
                ".parquet"
            ):
                return "wfa_ranking_parquet", ["wfa_studio"], True
            if name.endswith(".parquet"):
                return "wfa_parquet", ["wfa_studio", "results_library"], False
            if name.endswith(".csv") and ("_ranking_" in name or "_ranking-" in name):
                return "wfa_ranking_csv", ["wfa_studio"], True
            if name.endswith(".csv"):
                return "wfa_csv", ["wfa_studio"], True
        if parent == "statanalyser":
            if "summary" in name and name.endswith(".json"):
                return "statanalyser_summary_json", ["statanalyser_studio"], False
            if name.endswith(".csv"):
                return "statanalyser_tabular_output", ["statanalyser_studio"], True
            if name.endswith(".md") or name.endswith(".txt") or name.endswith(".json"):
                return "statanalyser_report_file", ["statanalyser_studio"], True
        if parent == "chart_payloads":
            return (
                "chart_payload",
                ["backtest_explorer", "metrics_explorer", "wfa_studio"],
                True,
            )
        return None, [], True

    def _source_stage_for_artifact(self, artifact_type: str) -> str:
        if artifact_type.startswith("portfolio"):
            return "backtester"
        if artifact_type.startswith("backtester") or artifact_type == "audit_sidecar":
            return "backtester"
        if artifact_type.startswith("metricstracker"):
            return "metricstracker"
        if artifact_type.startswith("wfa"):
            return VALIDATION_WORKFLOW_CANONICAL
        if artifact_type.startswith("statanalyser"):
            return "statanalyser"
        if artifact_type == "data_lineage_manifest_json":
            return "app_export"
        return "app_export"

    @staticmethod
    def _content_contract_for_artifact(artifact_type: str) -> str:
        if artifact_type == "data_lineage_manifest_json":
            return "data-lineage-manifest-v1"
        return artifact_type

    def _portfolio_detail_equity_artifact(
        self,
        run_id: str,
        artifacts: List[Path],
    ) -> Optional[Path]:
        registry_entry = self.registry.load_registry_entry(run_id)
        execution_bar_spec = self._dict_or_empty(
            registry_entry.get("execution_bar_spec")
        )
        if execution_bar_spec.get("unit") in {"minute", "hour"}:
            path = self._select_primary_artifact(
                artifacts,
                "portfolio_execution_equity_curve_parquet",
            )
            if path is None:
                raise ValueError(
                    "intraday backtest detail requires "
                    "portfolio_execution_equity_curve_parquet"
                )
            return path
        ordinary = self._select_primary_artifact(artifacts, "portfolio_equity_curve_parquet")
        if ordinary is not None:
            return ordinary
        for authority in artifacts:
            if authority.suffix.lower() != ".json":
                continue
            canonical = self._read_json_artifact(authority)
            if not isinstance(canonical, dict) or canonical.get("artifact_type") != "cash_spot_bundle":
                continue
            candidates = canonical.get("candidates") or []
            if canonical.get("validation", {}).get("status") != "valid" or len(candidates) != 1:
                raise ValueError("cash equity fallback requires validated native candidate")
            candidate = candidates[0]
            curve = Path(candidate["table_paths"]["equity_curve"])
            performance = self._read_json_artifact(curve.parent / "cash_performance.v1.json")
            report = candidate["run_validation"]["result_validation"]
            if (performance.get("candidate_id") != candidate.get("strategy_id")
                    or performance.get("request_hash") != candidate.get("request_hash")
                    or performance.get("source_content_hash") != candidate.get("source_content_hash")
                    or performance.get("source_bundle_id") != candidate.get("source_bundle_id")
                    or performance.get("result_hash") != report.get("result_hash")
                    or report.get("status") != "valid"
                    or str(curve) != performance["equity_curve"]["path"]):
                raise ValueError("cash native curve identity differs from canonical authority")
            if self._hash_file(curve).removeprefix("sha256:") != performance["equity_curve"]["sha256"]:
                raise ValueError("cash native curve byte hash differs")
            return curve
        return None

    def _select_primary_artifact(
        self,
        artifacts: List[Path],
        artifact_type: str,
    ) -> Optional[Path]:
        candidates = []
        for path in artifacts:
            kind, _, _ = self._classify_artifact(path)
            if kind == artifact_type:
                candidates.append(path)
        if not candidates:
            return None
        return sorted(candidates, key=lambda item: Path(io_path(item)).stat().st_mtime, reverse=True)[
            0
        ]
