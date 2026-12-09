from __future__ import annotations

import json
import os
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

from app.runtime.registry import AppRegistry
from app.runtime.module_identity import VALIDATION_WORKFLOW_CANONICAL
from app.runtime.runtime import AppRuntimeService
from app.runtime.run_progress import ProgressTracker

from .labels import load_app_config_metadata
from .payloads import AppPayloadService

JOB_WEIGHTS = {"autorunner": 1, "statanalyser": 1, "wfa": 2}
_MIN_SCHEDULER_CAPACITY = max(JOB_WEIGHTS.values()) + 1
_LARGE_MATRIX_VARIANT_THRESHOLD = 32
_HEAVY_JOB_RESERVATION_SECONDS = max(
    1,
    int(
        str(os.getenv("LO2CIN4BT_HEAVY_JOB_RESERVATION_SECONDS", "30")).strip() or "30"
    ),
)
_CANCEL_GRACE_SECONDS = max(
    1,
    int(str(os.getenv("LO2CIN4BT_APP_CANCEL_GRACE_SECONDS", "5")).strip() or "5"),
)
_MAX_RETAINED_TERMINAL_BATCHES = max(
    1,
    int(
        str(os.getenv("LO2CIN4BT_APP_RETAINED_TERMINAL_BATCHES", "50")).strip()
        or "50"
    ),
)
CONFIG_ROOTS = {
    "composition": ("workspace", "compositions"),
    "autorunner": ("workspace", "runs"),
    "wfa": ("workspace", "wfa"),
    "statanalyser": ("workspace", "statanalyser"),
}


class BatchCancellationRequested(RuntimeError):
    """Raised inside a worker at a scheduler checkpoint after user cancellation."""

    def __init__(self, message: str, *, run_id: Optional[str] = None):
        super().__init__(message)
        self.run_id = run_id


class AppBatchScheduler:
    def __init__(
        self,
        runtime: AppRuntimeService,
        registry: AppRegistry,
        payloads: AppPayloadService,
        *,
        server_session_id: str,
        publish_run_read_side: Callable[[str], None] | None = None,
    ):
        self.runtime = runtime
        self.registry = registry
        self.payloads = payloads
        self.server_session_id = str(server_session_id)
        self._publish_run_read_side = publish_run_read_side
        # One process-wide execution lane prevents CPU contention and keeps
        # per-job progress deterministic across backtest, WFA, and statistics.
        self.capacity = 1
        self._lock = threading.Lock()
        self._condition = threading.Condition(self._lock)
        self._active_weight = 0
        self._batches: Dict[str, Dict[str, Any]] = {}
        self._pending: List[Dict[str, str]] = []
        self._dispatcher = threading.Thread(target=self._dispatch_loop, daemon=True)
        self._dispatcher.start()

    def submit_batch(
        self, module: str, config_paths: List[str], *, batch_id: str | None = None
    ) -> Dict[str, Any]:
        batch_id = batch_id or self._new_batch_id()
        with self._lock:
            if batch_id in self._batches:
                return self._public_batch(self._batches[batch_id], include_events=True)
        created_at = self._now_iso()
        jobs: List[Dict[str, Any]] = []
        for index, config_path in enumerate(config_paths):
            job_module, resolved_config_path = self._resolve_job_config(
                module, config_path
            )
            if job_module == "composition":
                from app.runtime.composition_service import read_composition_job

                composition = read_composition_job(resolved_config_path)
                metadata = {"display_label": composition["name"], "badges": []}
            elif job_module == "wfa":
                # Admission owns the one read of the WFA wrapper and strategy.
                metadata = {"display_label": resolved_config_path.name}
            else:
                metadata = load_app_config_metadata(str(resolved_config_path), job_module)
            weight = self._job_weight(job_module, resolved_config_path)
            jobs.append(
                {
                    "job_id": f"{batch_id}_{index + 1:02d}",
                    "module": job_module,
                    "config_path": str(resolved_config_path),
                    "label": resolved_config_path.name,
                    "display_label": metadata.get("display_label"),
                    "label_badges": list(metadata.get("badges", [])),
                    "weight": weight,
                    "status": "queued",
                    "stage": "queued",
                    "stage_message": self._queue_message(job_module, weight),
                    "run_id": None,
                    "created_at": created_at,
                    "queued_monotonic": time.monotonic(),
                    "started_at": None,
                    "updated_at": created_at,
                    "stage_started_at": created_at,
                    "stage_durations": {},
                    "completed_at": None,
                    "logs": [],
                    "log_events": [],
                    "error": None,
                    "cancel_requested": False,
                    "cancel_requested_at": None,
                    "process": {"exit_observed": False},
                    "resources": {
                        "network_active": False,
                        "capacity_held": False,
                        "unsealed_temp_artifacts": 0,
                    },
                    "result_refs": {},
                }
            )
        batch = {
            "batch_id": batch_id,
            "module": module,
            "status": "queued",
            "created_at": created_at,
            "updated_at": created_at,
            "completed_at": None,
            "jobs": jobs,
            "events": [],
        }
        with self._condition:
            if batch_id in self._batches:
                return self._public_batch(self._batches[batch_id], include_events=True)
            self._batches[batch_id] = batch
            for job in jobs:
                self._pending.append({"batch_id": batch_id, "job_id": job["job_id"]})
            self._append_event(batch_id, "batch_submitted", {"job_count": len(jobs)})
            self._condition.notify_all()
        return self.get_batch(batch_id)

    def list_active_batches(self) -> List[Dict[str, Any]]:
        with self._lock:
            self._report_stale_cancellations_locked()
            rows = [
                self._public_batch(batch, include_events=False)
                for batch in self._batches.values()
                if batch["status"] in {"queued", "running"}
            ]
        rows.sort(key=lambda item: item.get("created_at", ""), reverse=True)
        return rows

    def submit_selected_replay(
        self, run_id: str, candidate_id: str, *, batch_id: str | None = None
    ) -> Dict[str, Any]:
        from app.runtime.selected_replay import SelectedReplayService, _read_json, _write_json
        service = SelectedReplayService(self.registry)
        with self._condition:
            plan = service.prepare_candidate(run_id, candidate_id)
            record = _read_json(plan.stage_dir / 'request.json')
            if record.get('batch_id') in self._batches:
                return self._public_batch(self._batches[record['batch_id']], include_events=True)
            if batch_id is not None and record.get('batch_id') != batch_id:
                raise ValueError("Desktop replay batch does not own the active attempt")
            batch_id = batch_id or self._new_batch_id()
            now = self._now_iso()
            job = {'job_id':batch_id + '_01', 'module':'selected_replay', 'config_path':'',
                   'label':candidate_id, 'display_label':candidate_id, 'label_badges':[], 'weight':1,
                   'status':'queued', 'stage':'queued', 'stage_message':'Selected replay queued',
                   'run_id':run_id, 'created_at':now, 'queued_monotonic':time.monotonic(),
                   'started_at':None, 'updated_at':now, 'stage_started_at':now, 'stage_durations':{},
                   'completed_at':None, 'logs':[], 'log_events':[], 'error':None,
                   'cancel_requested':False, 'cancel_requested_at':None,
                   'process':{'exit_observed':False}, 'resources':{'network_active':False,
                    'capacity_held':False, 'unsealed_temp_artifacts':0}, 'result_refs':{}, 'replay_plan':plan}
            self._batches[batch_id] = {'batch_id':batch_id,'module':'selected_replay','status':'queued',
                'created_at':now,'updated_at':now,'completed_at':None,'jobs':[job],'events':[]}
            record.update(batch_id=batch_id, job_id=job['job_id'])
            _write_json(plan.stage_dir / 'request.json', record)
            active_path = self.registry.app_paths['root'] / 'selected_replay_attempts' / (record['stable_key'] + '.json')
            _write_json(active_path, record)
            self._pending.append({'batch_id':batch_id,'job_id':job['job_id']})
            self._append_event(batch_id,'batch_submitted',{'job_count':1})
            self._condition.notify_all()
            return self._public_batch(self._batches[batch_id], include_events=True)

    def selected_replay_status(self, run_id: str, candidate_id: str) -> Dict[str, Any]:
        from app.runtime.selected_replay import _digest, _read_json
        self.registry.result_packages.require_candidate(run_id, candidate_id)
        stable = _digest({'source_run_id':run_id, 'source_candidate_id':candidate_id})
        record = _read_json(self.registry.app_paths['root'] / 'selected_replay_attempts' / (stable + '.json'))
        if not record:
            return {'status':'not_started', 'batch_id':None}
        return {'status':record['status'], 'batch_id':record.get('batch_id'), 'attempt_id':record['attempt_id']}

    def get_batch(self, batch_id: str) -> Dict[str, Any]:
        with self._lock:
            self._report_stale_cancellations_locked()
            batch = self._batches.get(batch_id)
            if batch is None:
                raise KeyError(batch_id)
            return self._public_batch(batch, include_events=True)

    def get_events_since(self, batch_id: str, cursor: Optional[int]) -> Dict[str, Any]:
        with self._lock:
            batch = self._batches.get(batch_id)
            if batch is None:
                raise KeyError(batch_id)
            high = batch.get("event_seq", 0)
            events = batch["events"]
            oldest = events[0]["seq"] if events else high + 1
            resync = cursor is not None and (cursor < oldest - 1 or cursor > high)
            if cursor is None or resync:
                return {"events": [], "next_cursor": high, "resync": resync,
                        "snapshot": self._public_batch(batch, include_events=False)}
            return {"events": [event.copy() for event in events if event["seq"] > cursor],
                    "next_cursor": high, "resync": False, "snapshot": None}

    def cancel_batch(self, batch_id: str) -> Dict[str, Any]:
        with self._condition:
            batch = self._batches.get(batch_id)
            if batch is None:
                raise KeyError(batch_id)
            if batch["status"] not in {"queued", "running"}:
                return self._public_batch(batch, include_events=True)

            now = self._now_iso()
            canceled_jobs = 0
            cancel_requested_jobs = 0
            for job in batch["jobs"]:
                status = str(job.get("status") or "")
                if status == "queued":
                    if job.get('replay_plan'):
                        from app.runtime.selected_replay import SelectedReplayService
                        SelectedReplayService(self.registry).cancel(job['replay_plan'], reason='Canceled before execution')
                    job["status"] = "canceled"
                    job["stage"] = "canceled"
                    job["stage_message"] = "Canceled before execution"
                    job["updated_at"] = now
                    job["completed_at"] = now
                    self._record_cancellation_proof(job)
                    self._append_job_log(
                        job, "canceled", "Canceled before execution"
                    )
                    canceled_jobs += 1
                elif status == "running" and not job.get("cancel_requested"):
                    job["cancel_requested"] = True
                    job["cancel_requested_at"] = now
                    job["stage_message"] = (
                        "Cancel requested; stopping at the next safe checkpoint"
                    )
                    job["updated_at"] = now
                    self._append_job_log(
                        job, "cancel_requested", "Stop requested by user"
                    )
                    cancel_requested_jobs += 1

            self._pending = [
                ref for ref in self._pending if ref["batch_id"] != batch_id
            ]
            self._append_event(
                batch_id,
                "batch_cancel_requested",
                {
                    "canceled_jobs": canceled_jobs,
                    "cancel_requested_jobs": cancel_requested_jobs,
                },
            )
            self._refresh_batch_status(batch_id)
            payload = self._public_batch(batch, include_events=True)
            if cancel_requested_jobs:
                # The bridge stops process-wide Rust work. Keep the sequential
                # lane occupied until it returns, even if the old worker exits.
                self._active_weight += 1
            self._condition.notify_all()

        if cancel_requested_jobs:
            def release_lane() -> None:
                with self._condition:
                    self._active_weight -= 1
                    self._condition.notify_all()

            def request_stop() -> None:
                try:
                    self._request_runtime_cancellation()
                finally:
                    release_lane()

            try:
                threading.Thread(target=request_stop, daemon=True).start()
            except RuntimeError:
                # The cancellation flag still lets the worker stop cooperatively.
                release_lane()
        return payload

    @staticmethod
    def _request_runtime_cancellation() -> None:
        # Long Rust matrix jobs run behind persistent server processes and do not
        # naturally hit Python-side cancel checkpoints until the batch returns.
        # Closing those helpers turns a user stop into a prompt failure/cancel.
        try:
            from runtime_transport.rust_core_bridge import cancel_active_rust_work

            cancel_active_rust_work()
        except Exception:
            # Best effort only; the job still carries the cancel_requested flag.
            return

    def _dispatch_loop(self) -> None:
        while True:
            with self._condition:
                next_ref = self._next_schedulable_job_ref()
                if next_ref is None:
                    self._condition.wait(timeout=0.5)
                    continue
                job = self._locate_job(next_ref["batch_id"], next_ref["job_id"])
                if job is None:
                    continue
                self._pending = [ref for ref in self._pending if ref != next_ref]
                self._active_weight += int(job["weight"])
                now = self._now_iso()
                job["status"] = "running"
                job["stage"] = "starting"
                job["stage_message"] = "Starting in the global sequential lane"
                job["started_at"] = now
                job["updated_at"] = now
                job["stage_started_at"] = now
                job["process"] = {"exit_observed": False}
                job["resources"] = {
                    "network_active": True,
                    "capacity_held": True,
                    "unsealed_temp_artifacts": None,
                }
                self._batches[next_ref["batch_id"]]["status"] = "running"
                self._batches[next_ref["batch_id"]]["updated_at"] = now
                self._append_event(
                    next_ref["batch_id"],
                    "job_started",
                    {
                        "job_id": job["job_id"],
                        "label": job["label"],
                        "display_label": job.get("display_label"),
                    },
                )
                threading.Thread(
                    target=self._run_job,
                    args=(next_ref["batch_id"], job["job_id"], int(job["weight"])),
                    daemon=True,
                ).start()

    def _finalize_canceled_job(
        self,
        batch_id: str,
        job_id: str,
        *,
        fallback_message: str,
        explicit_run_id: str = "",
    ) -> None:
        with self._lock:
            live_job = self._locate_job(batch_id, job_id)
            if live_job is None:
                return
            now = self._now_iso()
            cancellation_message = self._cancellation_message(
                live_job,
                fallback=fallback_message,
                now=now,
            )
            self._record_stage_duration(live_job, now)
            module = live_job.get("module")
            replay_plan = live_job.get("replay_plan")
            cleanup_run_id = explicit_run_id or str(live_job.get("run_id") or "")

        cleanup_log = ""
        cleanup_warning = ""
        if module == "selected_replay":
            from app.runtime.selected_replay import SelectedReplayService, _read_json

            try:
                if replay_plan is None:
                    raise ValueError("selected replay plan is missing")
                if (
                    _read_json(replay_plan.stage_dir / "status.json").get("status")
                    == "active"
                ):
                    SelectedReplayService(self.registry).cancel(
                        replay_plan, reason=cancellation_message
                    )
            except Exception as close_error:
                with self._lock:
                    live_job = self._locate_job(batch_id, job_id)
                    if live_job is not None:
                        live_job.update(
                            status="failed",
                            stage="failed",
                            stage_message=str(close_error),
                            error=str(close_error),
                            updated_at=now,
                            completed_at=now,
                        )
                        self._append_job_log(live_job, "failed", str(close_error))
                        self._append_event(
                            batch_id,
                            "job_finished",
                            {"job_id": job_id, "status": "failed"},
                        )
                return
        elif cleanup_run_id:
            try:
                removed_paths = self.registry.delete_run_artifacts(cleanup_run_id)
                if removed_paths:
                    cleanup_log = (
                        f"Removed {len(removed_paths)} partial run artifact path(s) "
                        f"for {cleanup_run_id}"
                    )
            except Exception as cleanup_exc:
                cleanup_warning = (
                    f"Partial run artifact cleanup failed for {cleanup_run_id}: {cleanup_exc}"
                )

        with self._lock:
            live_job = self._locate_job(batch_id, job_id)
            if live_job is None:
                return
            if module != "selected_replay" and cleanup_run_id:
                live_job["run_id"] = None
            live_job["status"] = "canceled"
            live_job["stage"] = "canceled"
            live_job["stage_message"] = cancellation_message
            live_job["error"] = None
            live_job["updated_at"] = now
            live_job["completed_at"] = now
            self._append_job_log(live_job, "canceled", cancellation_message)
            if cleanup_log:
                self._append_job_log(live_job, "canceled", cleanup_log)
            if cleanup_warning:
                self._append_job_log(live_job, "warning", cleanup_warning)
            self._append_event(
                batch_id,
                "job_canceled",
                {"job_id": job_id, "message": cancellation_message},
            )

    def _run_job(
        self, batch_id: str, job_id: str, job_weight: int | None = None
    ) -> None:
        heartbeat_stop = threading.Event()
        registry_entry: Dict[str, Any] = {}
        weight = int(job_weight) if job_weight is not None else 0
        progress_tracker = ProgressTracker()

        def heartbeat() -> None:
            while not heartbeat_stop.wait(5.0):
                with self._lock:
                    live_job = self._locate_job(batch_id, job_id)
                    if live_job is None:
                        return
                    if str(live_job.get("status") or "") != "running":
                        return
                    now = self._now_iso()
                    live_job["updated_at"] = now
                    batch = self._batches.get(batch_id)
                    if batch is not None:
                        batch["updated_at"] = now

        def emit(stage: str, message: str) -> None:
            with self._lock:
                live_job = self._locate_job(batch_id, job_id)
                if live_job is None:
                    return
                if live_job.get("cancel_requested"):
                    raise BatchCancellationRequested("Canceled by user request")
                now = self._now_iso()
                if live_job.get("stage") != stage:
                    self._record_stage_duration(live_job, now)
                    live_job["stage_started_at"] = now
                live_job["stage"] = stage
                live_job["stage_message"] = message
                live_job["updated_at"] = now
                self._append_job_log(live_job, stage, message)
                self._append_event(
                    batch_id,
                    "job_log",
                    {"job_id": job_id, "stage": stage, "message": message},
                )

        def publish_progress(stage: str, message: str, event: Dict[str, Any]) -> None:
            """Store one bounded structured event beside the legacy live fields."""

            with self._lock:
                live_job = self._locate_job(batch_id, job_id)
                if live_job is None:
                    return
                live_job["progress"] = dict(event)
                live_job["updated_at"] = self._now_iso()

        # Keep the existing two-argument callback contract for runtime modules;
        # newer stages can opt into the versioned structured channel.
        emit.progress = publish_progress  # type: ignore[attr-defined]
        emit.progress_tracker = progress_tracker  # type: ignore[attr-defined]

        try:
            with self._lock:
                job = self._locate_job(batch_id, job_id)
                if job is None:
                    return
                if job_weight is None:
                    weight = int(job["weight"])
                if job.get("cancel_requested"):
                    raise BatchCancellationRequested("Canceled by user request")
                module = str(job["module"])
                config_path = str(job["config_path"])
                replay_plan = job.get("replay_plan")
            threading.Thread(target=heartbeat, daemon=True).start()
            if module == 'selected_replay':
                result = self.runtime.run_selected_replay(replay_plan, emit)
                payload_module = None
            elif module == "autorunner":
                result = self.runtime.run_autorunner_config(config_path, emit)
                payload_module = "autorunner"
            elif module == "wfa":
                result = self.runtime.run_wfa_config(config_path, emit)
                payload_module = VALIDATION_WORKFLOW_CANONICAL
            elif module == "composition":
                result = self.runtime.run_composition_config(config_path, emit)
                # A composition is not an engine backtest. Its dedicated reader
                # must not generate pretend OHLC/benchmark backtest projections.
                payload_module = None
            else:
                result = self.runtime.run_statanalyser_config(config_path, emit)
                payload_module = "statanalyser"
            run_id = result.get("run_id")
            status = str(result.get("status", "completed"))
            failure = result.get("failure")
            with self._lock:
                live_job = self._locate_job(batch_id, job_id)
                if live_job is not None and live_job.get("cancel_requested"):
                    raise BatchCancellationRequested(
                        "Canceled by user request",
                        run_id=str(run_id or ""),
                    )
                if live_job is not None and run_id:
                    live_job["run_id"] = run_id
            registry_entry = self.registry.load_registry_entry(run_id) if run_id else {}
            if run_id and status in {"completed", "partial"} and payload_module is not None:
                def report_payload_step(event: Dict[str, Any]) -> None:
                    message = str(event.get("message") or "Post-processing")
                    emit("postprocessing", message)
                    publish_progress("postprocessing", message, event)

                self.payloads.ensure_run_payloads(
                    run_id,
                    module=payload_module,
                    on_step=report_payload_step,
                )
                if self._publish_run_read_side is not None:
                    self._publish_run_read_side(run_id)
            with self._lock:
                live_job = self._locate_job(batch_id, job_id)
                if live_job is not None:
                    now = self._now_iso()
                    self._record_stage_duration(live_job, now)
                    live_job["status"] = status
                    live_job["stage"] = registry_entry.get("status", status)
                    if module == "wfa" and registry_entry.get("display_label"):
                        live_job["display_label"] = registry_entry["display_label"]
                    terminal_message = self._terminal_status_message(status, failure)
                    live_job["stage_message"] = terminal_message
                    if status in {"failed", "partial"} and isinstance(
                        live_job.get("progress"), dict
                    ):
                        progress_event = dict(live_job["progress"])
                        if progress_tracker.last_successful_substep:
                            progress_event["last_successful_substep"] = (
                                progress_tracker.last_successful_substep
                            )
                        live_job["progress"] = {
                            **progress_event,
                            "status": "failed",
                            "failure_substep": progress_event.get("failure_substep")
                            or progress_event.get("substep"),
                            "message": str(
                                failure.get("message")
                                if isinstance(failure, dict)
                                else live_job.get("stage_message")
                            ),
                        }
                    live_job["run_id"] = run_id
                    live_job["updated_at"] = now
                    live_job["completed_at"] = now
                    live_job["result_refs"] = {
                        "module": module,
                        "run_id": run_id,
                        "semantic_label": registry_entry.get("semantic_label"),
                    }
                    if isinstance(failure, dict):
                        live_job["failure"] = failure
                        live_job["error"] = terminal_message
                        self._append_job_log(
                            live_job,
                            str(failure.get("stage") or "failed"),
                            terminal_message,
                        )
                    self._append_event(
                        batch_id,
                        "job_finished",
                        {"job_id": job_id, "run_id": run_id, "status": status},
                    )
        except BatchCancellationRequested as exc:
            self._finalize_canceled_job(
                batch_id,
                job_id,
                fallback_message=str(exc),
                explicit_run_id=exc.run_id or "",
            )
        except Exception as exc:
            with self._lock:
                live_job = self._locate_job(batch_id, job_id)
                cancel_requested = bool(live_job and live_job.get("cancel_requested"))
            if cancel_requested:
                self._finalize_canceled_job(
                    batch_id,
                    job_id,
                    fallback_message=str(exc) or "Canceled by user request",
                )
            else:
                with self._lock:
                    live_job = self._locate_job(batch_id, job_id)
                    if live_job is not None:
                        now = self._now_iso()
                        self._record_stage_duration(live_job, now)
                        live_job["status"] = "failed"
                        live_job["stage"] = "failed"
                        live_job["stage_message"] = str(exc)
                        if isinstance(live_job.get("progress"), dict):
                            progress_event = dict(live_job["progress"])
                            if progress_tracker.last_successful_substep:
                                progress_event["last_successful_substep"] = (
                                    progress_tracker.last_successful_substep
                                )
                            live_job["progress"] = {
                                **progress_event,
                                "status": "failed",
                                "failure_substep": progress_event.get("failure_substep")
                                or progress_event.get("substep"),
                                "message": str(exc),
                            }
                        live_job["error"] = str(exc)
                        live_job["updated_at"] = now
                        live_job["completed_at"] = now
                        self._append_job_log(live_job, "failed", str(exc))
                        self._append_event(
                            batch_id,
                            "job_failed",
                            {"job_id": job_id, "error": str(exc)},
                        )
        finally:
            heartbeat_stop.set()
            receipt = None
            with self._condition:
                live_job = self._locate_job(batch_id, job_id)
                if live_job is not None:
                    self._record_resource_release(live_job)
                    run_id = live_job.get("run_id")
                    if run_id:
                        receipt = {
                            "schema_version": "run_stage_timing.v1",
                            "timing_basis": "scheduler_emit_elapsed_wall_clock",
                            "run_id": run_id, "batch_id": batch_id, "job_id": job_id,
                            "module": live_job.get("module"), "status": live_job.get("status"),
                            "created_at": live_job.get("created_at"), "started_at": live_job.get("started_at"),
                            "completed_at": live_job.get("completed_at"),
                            "primary_created_at": registry_entry.get("created_at"),
                            "primary_completed_at": registry_entry.get("completed_at"),
                            "stage_durations": dict(live_job.get("stage_durations") or {}),
                        }
                self._active_weight = max(0, self._active_weight - weight)
                self._refresh_batch_status(batch_id)
                self._prune_terminal_batches_locked()
                self._condition.notify_all()
            if receipt is not None:
                try:
                    path = self.registry.build_run_paths(str(receipt["run_id"]))["snapshot_dir"] / "run_stage_timing.json"
                    if path.exists():
                        with path.open(encoding="utf-8") as stream:
                            if json.load(stream) != receipt:
                                raise ValueError("existing timing receipt differs")
                    else:
                        self.registry.write_snapshot_file(str(receipt["run_id"]), "run_stage_timing.json", receipt)
                except Exception as exc:
                    with self._lock:
                        live_job = self._locate_job(batch_id, job_id)
                        if live_job is not None:
                            self._append_job_log(live_job, "warning", f"Timing receipt could not be saved: {exc}")

    def _refresh_batch_status(self, batch_id: str) -> None:
        batch = self._batches.get(batch_id)
        if batch is None:
            return
        statuses = [job.get("status") for job in batch["jobs"]]
        if any(status in {"queued", "running"} for status in statuses):
            batch["status"] = (
                "running"
                if any(status == "running" for status in statuses)
                else "queued"
            )
            batch["updated_at"] = self._now_iso()
            return
        has_completed = any(status == "completed" for status in statuses)
        has_partial = any(status == "partial" for status in statuses)
        has_failed = any(status == "failed" for status in statuses)
        has_canceled = any(status == "canceled" for status in statuses)
        if has_failed and (has_completed or has_partial or has_canceled):
            batch["status"] = "partial"
        elif has_failed:
            batch["status"] = "failed"
        elif has_canceled and (has_completed or has_partial):
            batch["status"] = "partial"
        elif has_canceled:
            batch["status"] = "canceled"
        elif has_partial:
            batch["status"] = "partial"
        else:
            batch["status"] = "completed"
        if batch["completed_at"] is None:
            batch["completed_at"] = self._now_iso()
        batch["updated_at"] = batch["completed_at"]
        self._append_event(batch_id, "batch_status", {"status": batch["status"]})

    def _report_stale_cancellations_locked(self) -> None:
        """Report a delayed cancellation without pretending the worker exited."""

        now = self._now_iso()
        now_ts = self._parse_iso_timestamp(now)
        if now_ts is None:
            return
        for batch_id, batch in self._batches.items():
            for job in batch.get("jobs", []):
                if str(job.get("status") or "") != "running":
                    continue
                if not job.get("cancel_requested"):
                    continue
                requested_at = self._parse_iso_timestamp(
                    str(job.get("cancel_requested_at") or job.get("updated_at") or "")
                )
                if requested_at is None:
                    continue
                if (now_ts - requested_at).total_seconds() < _CANCEL_GRACE_SECONDS:
                    continue
                if job.get("cancel_stalled_reported"):
                    continue
                job["cancel_stalled_reported"] = True
                job["stage_message"] = (
                    "Stop requested; waiting for the active worker to exit safely"
                )
                job["updated_at"] = now
                self._append_job_log(
                    job,
                    "cancel_requested",
                    "Worker has not exited yet; resources remain reserved",
                )
                self._append_event(
                    batch_id,
                    "job_cancel_waiting",
                    {
                        "job_id": job["job_id"],
                        "message": job["stage_message"],
                    },
                )

    def _cancellation_message(
        self,
        job: Dict[str, Any],
        *,
        fallback: str,
        now: str,
    ) -> str:
        requested_at = self._parse_iso_timestamp(
            str(job.get("cancel_requested_at") or job.get("updated_at") or "")
        )
        now_ts = self._parse_iso_timestamp(now)
        if requested_at is None or now_ts is None:
            return fallback
        if (now_ts - requested_at).total_seconds() < _CANCEL_GRACE_SECONDS:
            return fallback
        return f"Canceled after stop request timeout ({_CANCEL_GRACE_SECONDS}s)"

    def _next_schedulable_job_ref(self) -> Optional[Dict[str, str]]:
        if self._active_weight:
            return None
        for ref in self._pending:
            job = self._locate_job(ref["batch_id"], ref["job_id"])
            if job is not None and job.get("status") == "queued":
                return ref
        return None

    def _locate_job(self, batch_id: str, job_id: str) -> Optional[Dict[str, Any]]:
        batch = self._batches.get(batch_id)
        if batch is None:
            return None
        for job in batch["jobs"]:
            if job["job_id"] == job_id:
                return job
        return None

    def _append_event(
        self, batch_id: str, event_type: str, payload: Dict[str, Any]
    ) -> None:
        batch = self._batches.get(batch_id)
        if batch is None:
            return
        batch["event_seq"] = batch.get("event_seq", 0) + 1
        batch["events"].append(
            {
                "type": event_type,
                "timestamp": self._now_iso(),
                **payload,
                "seq": batch["event_seq"],
            }
        )
        batch["updated_at"] = batch["events"][-1]["timestamp"]
        batch["events"] = batch["events"][-500:]

    def _public_batch(
        self, batch: Dict[str, Any], *, include_events: bool
    ) -> Dict[str, Any]:
        payload = {
            "server_session_id": self.server_session_id,
            "batch_id": batch["batch_id"],
            "module": batch["module"],
            "status": batch["status"],
            "created_at": batch["created_at"],
            "updated_at": batch.get("updated_at"),
            "completed_at": batch["completed_at"],
            "jobs": [
                {
                    "job_id": job["job_id"],
                    "module": job["module"],
                    "label": job["label"],
                    "display_label": job.get("display_label"),
                    "label_badges": list(job.get("label_badges", [])),
                    "status": job["status"],
                    "stage": job["stage"],
                    "stage_message": job.get("stage_message"),
                    "weight": job.get("weight"),
                    "run_id": job["run_id"],
                    "created_at": job.get("created_at"),
                    "started_at": job.get("started_at"),
                    "updated_at": job.get("updated_at"),
                    "stage_started_at": job.get("stage_started_at"),
                    "stage_durations": dict(job.get("stage_durations", {})),
                    "completed_at": job.get("completed_at"),
                    "error": job["error"],
                    "failure": dict(job.get("failure") or {}),
                    "cancel_requested": bool(job.get("cancel_requested")),
                    "cancel_requested_at": job.get("cancel_requested_at"),
                    "process": dict(job.get("process") or {}),
                    "resources": dict(job.get("resources") or {}),
                    "logs": list(job.get("logs", [])),
                    "log_events": list(job.get("log_events", [])),
                    "progress": dict(job.get("progress") or {}),
                    "result_refs": dict(job.get("result_refs", {})),
                }
                for job in batch["jobs"]
            ],
        }
        if include_events:
            payload["events"] = list(batch["events"])
        return payload

    @staticmethod
    def _record_resource_release(job: Dict[str, Any]) -> None:
        """Record cleanup only after the runtime call returned to its worker."""

        job["process"] = {"exit_observed": True}
        job["resources"] = {
            "network_active": False,
            "capacity_held": False,
            "unsealed_temp_artifacts": 0,
        }

    @staticmethod
    def _record_cancellation_proof(job: Dict[str, Any]) -> None:
        """Record proof that a canceled queued job owns no live resources."""

        AppBatchScheduler._record_resource_release(job)

    def _prune_terminal_batches_locked(self) -> None:
        """Bound in-memory UI history; durable run history remains in the registry."""

        terminal = [
            batch
            for batch in self._batches.values()
            if batch.get("status") not in {"queued", "running"}
            and all(
                bool((job.get("process") or {}).get("exit_observed"))
                for job in batch.get("jobs", [])
            )
        ]
        excess = len(terminal) - _MAX_RETAINED_TERMINAL_BATCHES
        if excess <= 0:
            return
        terminal.sort(
            key=lambda item: str(
                item.get("completed_at") or item.get("updated_at") or ""
            )
        )
        for batch in terminal[:excess]:
            self._batches.pop(str(batch.get("batch_id") or ""), None)

    def _resolve_job_config(self, module: str, config_path: str) -> tuple[str, Path]:
        raw_path = Path(str(config_path or "").strip())
        if not raw_path.name:
            raise ValueError("config_path cannot be empty")
        if raw_path.suffix.lower() != ".json":
            raise ValueError(f"Batch config must be a .json file: {config_path}")
        self._reject_legacy_config_alias(raw_path.name)
        if module in {"wfa", "mixed"}:
            from validation_workflow.strategy_source import REPO_ROOT, resolve_wfa_wrapper_path

            repo_root = resolve_wfa_wrapper_path(getattr(self.runtime, "repo_root", REPO_ROOT))
            resolved = resolve_wfa_wrapper_path(raw_path, repo_root=repo_root)
        else:
            resolved = raw_path.resolve()
            repo_root = Path(getattr(self.runtime, "repo_root", Path.cwd())).resolve()
        if not resolved.exists():
            raise ValueError(f"Batch config file does not exist: {config_path}")
        from app.runtime.builtin_configs import builtin_configs

        product_root = Path(getattr(self.runtime, "product_root", repo_root)).resolve()
        for builtin_module in ("autorunner", "wfa"):
            if resolved == builtin_configs(product_root, builtin_module).get(resolved.name):
                if module not in {builtin_module, "mixed"}:
                    raise ValueError("Builtin CONFIG module differs from requested batch module")
                return builtin_module, resolved
        try:
            resolved.relative_to(repo_root)
        except ValueError as exc:
            raise ValueError(
                f"Batch config escaped repo workspace: {config_path}"
            ) from exc

        job_module = self._resolve_job_module(module, resolved, repo_root)
        if job_module == "composition":
            analysis_root = repo_root / "workspace" / "composition_analysis"
            if not analysis_root.is_symlink() and analysis_root.resolve() == analysis_root:
                try:
                    resolved.relative_to(analysis_root)
                except ValueError:
                    pass
                else:
                    from app.runtime.composition_service import read_composition_job
                    job = read_composition_job(resolved)
                    if job.get("schema_version") != "strategy_composition_job.v2":
                        raise ValueError("Composition analysis root requires a valid v2 job")
                    return job_module, resolved
        expected_parts = CONFIG_ROOTS.get(job_module)
        if expected_parts is None:
            raise ValueError(f"Unsupported batch module: {job_module}")
        expected_root = repo_root.joinpath(*expected_parts).resolve()
        try:
            resolved.relative_to(expected_root)
        except ValueError as exc:
            raise ValueError(
                f"{job_module} batch config must be under {expected_root}: {config_path}"
            ) from exc
        return job_module, resolved

    def _job_weight(self, job_module: str, config_path: Path) -> int:
        del job_module, config_path
        return 1


    def _queue_message(self, job_module: str, weight: int) -> str:
        del job_module, weight
        return "Queued: waiting for the previous job to reach a terminal state."

    @staticmethod
    def _load_json_config(config_path: Path) -> Dict[str, Any]:
        try:
            payload = json.loads(config_path.read_text(encoding="utf-8-sig"))
        except (OSError, UnicodeError, json.JSONDecodeError) as exc:
            raise ValueError(f"Unable to read config {config_path}: {exc}") from exc
        if not isinstance(payload, dict):
            raise ValueError(f"Config {config_path} must contain a JSON object")
        return payload


    @staticmethod
    def _record_stage_duration(job: Dict[str, Any], ended_at: str) -> None:
        stage = str(job.get("stage") or "").strip()
        started_at = str(job.get("stage_started_at") or "").strip()
        if not stage or not started_at:
            return
        try:
            start = datetime.fromisoformat(started_at)
            end = datetime.fromisoformat(ended_at)
        except ValueError:
            return
        elapsed = max(0.0, (end - start).total_seconds())
        durations = job.get("stage_durations")
        if not isinstance(durations, dict):
            durations = {}
            job["stage_durations"] = durations
        durations[stage] = round(float(durations.get(stage, 0.0)) + elapsed, 3)


    @staticmethod
    def _parameter_domain_values(spec: Any) -> List[Any]:
        if isinstance(spec, list):
            return list(spec)
        if not isinstance(spec, dict):
            return []
        if isinstance(spec.get("values"), list):
            return list(spec["values"])
        if str(spec.get("type", "")).lower() == "range" or {"start", "end"}.issubset(
            spec.keys()
        ):
            try:
                start_raw = spec.get("start")
                end_raw = spec.get("end")
                if start_raw is None or end_raw is None:
                    return []
                start = int(start_raw)
                end = int(end_raw)
                step = int(spec.get("step") or 1)
            except (TypeError, ValueError):
                return []
            if step == 0:
                return []
            if start <= end and step > 0:
                return list(range(start, end + 1, step))
            if start >= end and step < 0:
                return list(range(start, end - 1, step))
        return []

    @staticmethod
    def _first_present(*values: Any) -> Any:
        for value in values:
            if value is not None:
                return value
        return None

    @staticmethod
    def _positive_int(value: Any, *, default: int) -> int:
        try:
            parsed = int(value)
        except (TypeError, ValueError):
            return default
        return parsed if parsed > 0 else default

    @staticmethod
    def _reject_legacy_config_alias(name: str) -> None:
        if str(name).startswith("strategy-run-v2-"):
            raise ValueError(
                "Legacy config alias strategy-run-v2-* is no longer accepted; use the canonical strategy-run-* filename."
            )
        if str(name).startswith("wfa-run-v2-"):
            raise ValueError(
                "Legacy config alias wfa-run-v2-* is no longer accepted; use the canonical wfa-run-* filename."
            )

    @staticmethod
    def _resolve_job_module(module: str, config_path: Path, repo_root: Path) -> str:
        if module != "mixed":
            return module
        resolved = Path(config_path).resolve()
        for candidate_module, parts in CONFIG_ROOTS.items():
            expected_root = Path(repo_root).joinpath(*parts).resolve()
            try:
                resolved.relative_to(expected_root)
            except ValueError:
                continue
            return candidate_module
        return "autorunner"

    @staticmethod
    def _new_batch_id() -> str:
        return (
            datetime.now().strftime("%Y%m%d_%H%M%S_")
            + f"{int(time.time_ns()) % 1000000:06d}"
        )

    @staticmethod
    def _now_iso() -> str:
        return datetime.now().astimezone().isoformat(timespec="seconds")

    @staticmethod
    def _now_utc_iso() -> str:
        return datetime.now(timezone.utc).isoformat(timespec="seconds").replace(
            "+00:00", "Z"
        )

    @classmethod
    def _append_job_log(
        cls,
        job: Dict[str, Any],
        stage: str,
        message: str,
        *,
        timestamp: Optional[str] = None,
    ) -> None:
        """Append compatible text plus one bounded authoritative UTC event."""

        stage_text = str(stage or "unknown")
        message_text = str(message or "")
        text = f"[{stage_text}] {message_text}"
        job["logs"] = (list(job.get("logs") or []) + [text])[-250:]
        job["log_events"] = (
            list(job.get("log_events") or [])
            + [
                {
                    "schema_version": "run_log_event.v1",
                    "timestamp_utc": timestamp or cls._now_utc_iso(),
                    "stage": stage_text,
                    "message": message_text,
                    "text": text,
                }
            ]
        )[-250:]

    @staticmethod
    def _terminal_status_message(status: str, failure: Any) -> str:
        """Never replace an emitted failure message with generic terminal text."""

        if isinstance(failure, dict):
            exact_message = str(failure.get("message") or "").strip()
            if exact_message:
                return exact_message
        return f"Finished with status {status}"

    @staticmethod
    def _parse_iso_timestamp(raw: str) -> Optional[datetime]:
        value = str(raw or "").strip()
        if not value:
            return None
        try:
            return datetime.fromisoformat(value)
        except ValueError:
            return None
