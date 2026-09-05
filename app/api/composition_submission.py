"""Durable submission receipts around the existing in-memory FIFO.

A committed claim precedes enqueue. An uncertain claim never enqueues again,
including after a server restart; it requires checking the Run Center.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4

from app.runtime.composition_service import validate_composition_job


class CompositionSubmissionError(ValueError):
    def __init__(self, code: str, message: str, status: int = 409):
        super().__init__(message)
        self.code, self.status = code, status


class CompositionSubmissions:
    def __init__(self, service, sources):
        self.service, self.sources = service, sources
        self.root = service.registry.app_paths["root"].resolve()
        self.path = self.root / "composition_submissions.sqlite3"

    @contextmanager
    def _transaction(self):
        if self.path.is_symlink() or self.path.resolve().parent != self.root:
            raise CompositionSubmissionError(
                "composition_submission_storage", "提交紀錄路徑無效。", 503
            )
        connection = sqlite3.connect(self.path, timeout=10, isolation_level=None)
        try:
            connection.execute("PRAGMA synchronous=FULL")
            connection.execute("BEGIN IMMEDIATE")
            connection.execute("""CREATE TABLE IF NOT EXISTS submissions (
                key TEXT PRIMARY KEY, request_hash TEXT NOT NULL,
                session_id TEXT NOT NULL, batch_id TEXT
            )""")
            yield connection
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
        finally:
            connection.close()

    def submit(self, job: dict, key: str | None) -> dict:
        validate_composition_job(job)
        if not isinstance(key, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", key):
            raise CompositionSubmissionError(
                "composition_submission_key",
                "需要有效的提交識別碼，請重新整理介面。",
                422,
            )
        data = json.dumps(
            job,
            sort_keys=True,
            ensure_ascii=False,
            allow_nan=False,
            separators=(",", ":"),
        ).encode("utf-8")
        digest = hashlib.sha256(data).hexdigest()
        scheduler = self.service.scheduler
        with self._transaction() as connection:
            previous = connection.execute(
                "SELECT request_hash, session_id, batch_id FROM submissions WHERE key=?",
                (key,),
            ).fetchone()
            if previous:
                if previous[0] != digest:
                    raise CompositionSubmissionError(
                        "composition_submission_conflict",
                        "同一提交識別碼不能用於不同配置。",
                    )
                if previous[2] is None:
                    raise CompositionSubmissionError(
                        "composition_submission_unconfirmed",
                        "提交仍在處理或結果未能確認，未有重新建立。請稍後重試，或到執行中心核對。",
                    )
                if previous[1] != scheduler.server_session_id:
                    raise self._unavailable()
                try:
                    return scheduler.get_batch(previous[2])
                except KeyError:
                    raise self._unavailable() from None
            # Source admission precedes the durable claim. Replays do not need
            # the old source to still exist and never create another config.
            path = self._prepare(job, data)
            connection.execute(
                "INSERT INTO submissions VALUES (?, ?, ?, NULL)",
                (key, digest, scheduler.server_session_id),
            )
        # Do not hold the receipt DB while executing scheduler callbacks. If
        # enqueue or the final write fails, the committed claim blocks repeats.
        response = scheduler.submit_batch("composition", [str(path)])
        with self._transaction() as connection:
            connection.execute(
                "UPDATE submissions SET batch_id=? WHERE key=?",
                (response["batch_id"], key),
            )
        return response

    @staticmethod
    def _unavailable():
        return CompositionSubmissionError(
            "composition_submission_unavailable",
            "這次提交已有紀錄，但即時批次已不可讀。未有重新建立；請到執行中心及已儲存組合核對。",
        )

    def _prepare(self, job: dict, data: bytes) -> Path:
        for source in job["sources"]:
            identity = source["identity"]
            self.sources.describe(
                identity["run_id"],
                identity["candidate_id"],
                source["weight_bps"],
                expected_identity=identity,
            )
        target = Path(self.service.repo_root).resolve()
        for part in ("workspace", "compositions"):
            target = target / part
            if self.service.registry.result_packages._is_directory_link(target):
                raise ValueError("Composition config directory cannot be redirected")
            target.mkdir(exist_ok=True)
            if target.resolve() != target:
                raise ValueError("Composition config directory escaped workspace")
        path = target / ("composition-" + uuid4().hex + ".json")
        with path.open("xb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        return path
