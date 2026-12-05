from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import secrets
import threading
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional


from app.api.labels import (
    decorate_config_item,
    DEFAULT_STRATEGY_BADGE,
)

from .builtin_configs import builtin_configs
from .module_identity import VALIDATION_WORKFLOW_CANONICAL
from .runtime_support import (
    _STAGE_ORDER,
)

# Mixin attributes are supplied by AppRuntimeService composition.
# mypy: disable-error-code="attr-defined"


class AppJobManager:
    """Single foreground job manager for the browser-first app."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._current: Dict[str, Any] = {
            "running": False,
            "job_type": None,
            "label": "",
            "status": "idle",
            "run_id": None,
            "logs": [],
            "error": None,
        }
        self._thread: Optional[threading.Thread] = None

    def snapshot(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "running": self._current["running"],
                "job_type": self._current["job_type"],
                "label": self._current["label"],
                "status": self._current["status"],
                "run_id": self._current["run_id"],
                "logs": list(self._current["logs"]),
                "error": self._current["error"],
            }

    def start(
        self,
        job_type: str,
        label: str,
        target: Callable[[Callable[[str, str], None]], Dict[str, Any]],
    ) -> tuple[bool, str]:
        with self._lock:
            if self._current["running"]:
                return False, "An app job is already running."
            self._current = {
                "running": True,
                "job_type": job_type,
                "label": label,
                "status": "queued",
                "run_id": None,
                "logs": [f"Queued {job_type}: {label}"],
                "error": None,
            }

        def emit(stage: str, message: str) -> None:
            with self._lock:
                self._current["status"] = stage
                self._current["logs"].append(f"[{stage}] {message}")
                self._current["logs"] = self._current["logs"][-200:]

        def runner() -> None:
            try:
                emit("running", f"Starting {label}")
                result = target(emit)
                with self._lock:
                    self._current["running"] = False
                    self._current["status"] = str(result.get("status", "completed"))
                    self._current["run_id"] = result.get("run_id")
                    self._current["logs"].append(
                        f"[completed] {label} -> {result.get('run_id', 'no-run-id')}"
                    )
            except Exception as exc:  # pragma: no cover - defensive
                with self._lock:
                    self._current["running"] = False
                    self._current["status"] = "failed"
                    self._current["error"] = str(exc)
                    self._current["logs"].append(f"[failed] {exc}")

        self._thread = threading.Thread(target=runner, daemon=True)
        self._thread.start()
        return True, "Job started."


class _RegistryStateMixin:
    def list_run_configs(self) -> List[Dict[str, Any]]:
        return self._list_configs(self.workspace["runs"], "autorunner")

    def list_wfa_configs(self) -> List[Dict[str, Any]]:
        return self._list_configs(self.workspace["wfa"], "wfa")

    def list_statanalyser_configs(self) -> List[Dict[str, Any]]:
        # Factor/statanalyser execution is not enabled from Run Center yet.  Do
        # not mirror backtest configs into the disabled factor-analysis column.
        return []

    def _list_configs(self, directory: Path, module: str) -> List[Dict[str, Any]]:
        rows = []
        show_hidden = str(os.getenv("LO2CIN4BT_SHOW_HIDDEN_CONFIGS", "")).strip() in {
            "1",
            "true",
            "yes",
        }
        visibility_entries = {}
        sidecar = self.workspace["runs"].parent / "config-visibility.json"
        if sidecar.exists():
            try:
                catalog = json.loads(sidecar.read_text(encoding="utf-8-sig"))
                entries = catalog["internal_configs"]
                if catalog.get("schema_version") != 1 or not isinstance(entries, list):
                    raise ValueError("invalid schema")
                for entry in entries:
                    relative = entry["path"]
                    digest = entry["sha256"]
                    parts = relative.split("/") if isinstance(relative, str) else []
                    if (len(parts) != 2 or parts[0] not in {"runs", "wfa"}
                        or parts[1] in {"", ".", ".."} or "\\" in parts[1]
                        or not parts[1].endswith(".json") or relative in visibility_entries
                        or not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest)
                        or entry.get("visibility") != "internal"
                        or not isinstance(entry.get("evidence"), list) or not entry["evidence"]
                        or not all(isinstance(value, str) and value for value in entry["evidence"])):
                        raise ValueError("invalid entry")
                    visibility_entries[relative] = digest
            except (OSError, ValueError, KeyError, TypeError, json.JSONDecodeError):
                logging.getLogger(__name__).warning("Invalid config visibility catalog; entries ignored")
                visibility_entries = {}
        authoritative = builtin_configs(self.product_root, module)
        custom = (path for path in directory.glob("*.json") if path.name not in authoritative)
        for path in [*authoritative.values(), *custom]:
            builtin = path == authoritative.get(path.name)
            if "template" in path.stem.lower():
                continue
            try:
                raw_bytes = path.read_bytes()
                raw_text = raw_bytes.decode("utf-8-sig")
                payload = json.loads(raw_text)
            except (OSError, json.JSONDecodeError) as exc:
                raise ValueError(f"Unable to read config {path}: {exc}") from exc
            if not isinstance(payload, dict):
                raise ValueError(f"Config must contain a JSON object: {path}")
            relative = f"{directory.name}/{path.name}"
            expected_hash = visibility_entries.get(relative)
            sidecar_hidden = False
            if expected_hash and not builtin:
                sidecar_hidden = hashlib.sha256(raw_bytes).hexdigest() == expected_hash
                if not sidecar_hidden:
                    logging.getLogger(__name__).warning("Stale config visibility entry: %s", relative)
            if not show_hidden and (sidecar_hidden or self._is_hidden_config_item(path, payload)):
                continue
            item = decorate_config_item(
                    {
                        "label": path.name,
                        "value": str(path.resolve()),
                        "module": module,
                        "raw_config": payload,
                        "config_hash": hashlib.sha1(
                            raw_text.encode("utf-8", errors="ignore")
                        ).hexdigest()[:6],
                        "config_created_at": path.stat().st_ctime,
                        "config_mtime": path.stat().st_mtime,
                        "summary": {
                            "source": payload.get("dataloader", {}).get(
                                "source", "unknown"
                            ),
                            "strategy_mode": payload.get("backtester", {}).get(
                                "strategy_mode", "auto"
                            ),
                            "has_strategy_contract": bool(
                                payload.get("backtester", {}).get(
                                    "strategy_contract_path"
                                )
                            ),
                        },
                        "platform": payload.get("platform", {}),
                    },
                    module,
                )
            metadata = payload.get("metadata")
            notes = metadata.get("notes") if isinstance(metadata, dict) else None
            if isinstance(notes, list) and all(isinstance(note, str) for note in notes):
                item["summary"]["notes"] = notes
            item["catalog_kind"] = "builtin" if builtin else "custom"
            item["is_default"] = builtin
            item["badges"] = [badge for badge in item.get("badges", []) if badge != DEFAULT_STRATEGY_BADGE]
            if builtin:
                item["badges"].insert(0, DEFAULT_STRATEGY_BADGE)
            rows.append(item)
        rows.sort(
            key=lambda item: (
                self._config_sort_date(item),
                float(item.get("config_mtime", 0) or 0),
                str(item.get("display_label") or item.get("label") or ""),
            ),
            reverse=True,
        )
        return rows

    @staticmethod
    def _is_hidden_config_item(path: Path, payload: Dict[str, Any]) -> bool:
        platform = payload.get("platform", {}) if isinstance(payload, dict) else {}
        if not isinstance(platform, dict):
            platform = {}
        visibility = str(platform.get("visibility", "")).strip().lower()
        if visibility in {"hidden", "internal", "dev", "fixture"}:
            return True

        display_label = str(platform.get("display_label", "")).strip().lower()
        stem = path.stem.lower()
        universe = payload.get("universe", {}) if isinstance(payload, dict) else {}
        symbols = universe.get("symbols", []) if isinstance(universe, dict) else []
        symbol_set = {str(symbol).upper() for symbol in symbols if symbol}
        universe_policy = (
            str(universe.get("universe_policy", "")).strip().lower()
            if isinstance(universe, dict)
            else ""
        )

        fixture_markers = (
            "sample" in stem
            or "fixture" in stem
            or "hidden from metrics selector" in display_label
            or universe_policy in {"static_sample", "sample", "fixture"}
            or bool(symbol_set)
            and symbol_set.issubset({"AAA", "BBB", "CCC", "ASSET"})
        )
        return fixture_markers

    @staticmethod
    def _config_sort_date(item: Dict[str, Any]) -> int:
        label = str(
            item.get("canonical_config_filename")
            or item.get("display_label")
            or item.get("filename")
            or item.get("label")
            or ""
        )
        match = re.search(r"(20\d{6})", label)
        if not match:
            return 0
        try:
            return int(match.group(1))
        except ValueError:
            return 0

    def _base_registry(
        self,
        *,
        run_id: str,
        module: str,
        entrypoint: str,
        status: str,
    ) -> Dict[str, Any]:
        return {
            "schema_version": "1.0",
            "contract_id": "lo2cin4bt-app-run-registry-v1",
            "run_id": run_id,
            "entrypoint": entrypoint,
            "owner_type": "app_server"
            if self.app_server_session_id
            else "direct_runtime",
            "server_session_id": self.app_server_session_id or None,
            "module": module,
            "status": status,
            "created_at": self._now_iso(),
            "completed_at": None,
            "symbol": "pending",
            "execution_stream_id": "pending",
            "decision_stream_id": "pending",
            "execution_bar_spec": None,
            "strategy_mode": "pending",
            "config_filename": "",
            "semantic_label": "pending",
            "display_label": "pending",
            "run_type": "pending",
            "config_snapshot_dir": "",
            "artifact_manifest_path": "",
            "dataloader_health_path": "",
            "data_lineage_manifest_path": "",
            "lineage_status": "pending",
            "warning_count": 0,
            "error_count": 0,
        }

    @staticmethod
    def _new_stage_status(run_id: str, module: str) -> Dict[str, Any]:
        module_stage_defaults = {
            "autorunner": {
                VALIDATION_WORKFLOW_CANONICAL: "skipped",
            },
            "statanalyser": {
                "backtester": "skipped",
                "valid": "skipped",
                "metricstracker": "skipped",
                VALIDATION_WORKFLOW_CANONICAL: "skipped",
            },
            VALIDATION_WORKFLOW_CANONICAL: {
                "dataloader": "skipped",
                "backtester": "skipped",
                "valid": "skipped",
                "metricstracker": "skipped",
                "statanalyser": "skipped",
            },
        }
        defaults = module_stage_defaults.get(str(module), {})
        return {
            "run_id": run_id,
            "module": module,
            "status": "running",
            "current_stage": "config_validation",
            "stages": [
                {
                    "stage": stage,
                    "status": defaults.get(stage, "pending"),
                    "optional": stage == "statanalyser",
                    "message": (
                        "Stage not part of this workflow"
                        if defaults.get(stage) == "skipped"
                        else None
                    ),
                }
                for stage in _STAGE_ORDER
            ],
        }

    @staticmethod
    def _mark_stage(
        stage_status: Dict[str, Any],
        stage_name: str,
        status: str,
        message: str,
    ) -> None:
        stage_status["current_stage"] = stage_name
        for item in stage_status["stages"]:
            if item["stage"] == stage_name:
                item["status"] = status
                item["message"] = message
        if status == "failed" and not any(
            stage["optional"]
            for stage in stage_status["stages"]
            if stage["stage"] == stage_name
        ):
            stage_status["status"] = "failed"
            return
        statuses = [stage["status"] for stage in stage_status["stages"]]
        if all(item in {"completed", "skipped"} for item in statuses):
            stage_status["status"] = "completed"
        elif any(item == "failed" for item in statuses):
            stage_status["status"] = "partial"
        else:
            stage_status["status"] = "running"

    def _fail_run(
        self,
        *,
        run_id: str,
        registry_payload: Dict[str, Any],
        stage_status: Dict[str, Any],
        stage_name: str,
        message: str,
        failure: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        effective_failure = failure or {
            "schema_version": "run_failure.v1",
            "error_code": f"{stage_name}_failure",
            "stage": stage_name,
            "message": message,
        }
        self._mark_stage(stage_status, stage_name, "failed", message)
        stage_status["status"] = "failed"
        stage_status["failure"] = effective_failure
        for item in stage_status["stages"]:
            if item["stage"] == stage_name:
                item["failure"] = effective_failure
        registry_payload["current_stage"] = stage_name
        registry_payload["current_stage_message"] = message
        registry_payload["status"] = "failed"
        registry_payload["completed_at"] = self._now_iso()
        registry_payload["error_count"] = 1
        registry_payload["errors"] = [message]
        registry_payload["failure"] = effective_failure
        registry_payload["lineage_status"] = "unknown"
        try:
            lineage_path = self.registry.build_run_paths(run_id)["data_lineage_manifest"]
            if self.registry.result_packages.commit_path(run_id).is_file():
                self.registry.result_packages.verify_artifact_path(run_id, lineage_path)
                registry_payload["lineage_status"] = self._read_json_artifact(lineage_path).get("lineage_status", "unknown")
            else:
                self._write_unknown_data_lineage_manifest(
                    run_id=run_id,
                    module=str(registry_payload.get("module") or "unknown"),
                    message=message,
                )
            registry_payload["data_lineage_manifest_path"] = str(lineage_path)
        except Exception as exc:  # pragma: no cover - defensive closeout path
            registry_payload.setdefault("warnings", [])
            if isinstance(registry_payload["warnings"], list):
                registry_payload["warnings"].append(
                    f"Unable to verify or write failed-run lineage manifest: {exc}"
                )
        self.registry.write_stage_status(run_id, stage_status)
        self.registry.write_registry_entry(registry_payload)
        result: Dict[str, Any] = {
            "run_id": run_id,
            "status": "failed",
            "failure": effective_failure,
        }
        return result

    @staticmethod
    def _semantic_label_from_config(config_file: Path) -> str:
        return config_file.stem.replace(".user", "")

    @staticmethod
    def _load_app_config_metadata(config_file: Path) -> Dict[str, Any]:
        try:
            payload = json.loads(config_file.read_text(encoding="utf-8-sig"))
        except (OSError, json.JSONDecodeError) as exc:
            raise ValueError(
                f"Unable to read config metadata {config_file}: {exc}"
            ) from exc
        return _RegistryStateMixin._app_config_metadata(payload, config_file)

    @staticmethod
    def _app_config_metadata(payload: Any, config_file: Path) -> Dict[str, Any]:
        if not isinstance(payload, dict):
            raise ValueError(f"Config metadata requires a JSON object: {config_file}")
        config_meta = payload.get("platform", {})
        if config_meta is None:
            config_meta = {}
        if not isinstance(config_meta, dict):
            raise ValueError(
                f"Config platform metadata requires a JSON object: {config_file}"
            )
        return {
            "display_label": str(config_meta.get("display_label", "")).strip(),
            "run_type": str(config_meta.get("run_type", "")).strip().lower(),
            "is_default": config_meta.get("is_default") is True,
        }

    @staticmethod
    def _extract_symbol(dataloader_config: Dict[str, Any]) -> str:
        source = str(dataloader_config.get("source", "yfinance"))
        if source == "binance":
            return str(
                dataloader_config.get("binance_config", {}).get("symbol", "BTCUSDT")
            )
        if source == "yfinance":
            return str(
                dataloader_config.get("yfinance_config", {}).get("symbol", "AAPL")
            )
        if source == "coinbase":
            return str(
                dataloader_config.get("coinbase_config", {}).get("symbol", "BTC-USD")
            )
        return "X"

    @staticmethod
    def _hash_file(path: Path) -> str:
        from runtime_contracts.windows_path_io import io_path
        readable = Path(io_path(path))
        if not readable.exists() or not readable.is_file():
            return ""
        return "sha256:" + hashlib.sha256(readable.read_bytes()).hexdigest()

    @staticmethod
    def _now_iso() -> str:
        return datetime.now().astimezone().isoformat(timespec="seconds")

    @staticmethod
    def _new_run_id() -> str:
        return datetime.now().strftime("%Y%m%d") + "_" + secrets.token_hex(6)
