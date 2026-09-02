"""Durable result dependency reservations; control-plane I/O, not result math.

Reservation and deletion acquire the same SQLite write transaction, including
source verification or file deletion. A source cannot disappear between the
verification and reservation. Running jobs and saved compositions both pin it.
"""

from __future__ import annotations

import re
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Callable, Iterator, Sequence


class ResultDependencyError(ValueError):
    def __init__(self, code: str, message: str, *, dependents: Sequence[str] = ()):
        super().__init__(message)
        self.code = code
        self.dependents = list(dependents)


class ResultDependencies:
    def __init__(self, app_root: Path):
        self.root = Path(app_root).resolve()
        self.path = self.root / "result_dependencies.sqlite3"

    @staticmethod
    def _id(value: str) -> str:
        if not isinstance(value, str) or not re.fullmatch(
            r"[A-Za-z0-9][A-Za-z0-9_.-]{0,254}", value
        ):
            raise ResultDependencyError(
                "invalid_run_id", "Dependency run ID is invalid"
            )
        return value

    @contextmanager
    def _transaction(self) -> Iterator[sqlite3.Connection]:
        self.root.mkdir(parents=True, exist_ok=True)
        if self.path.is_symlink() or self.path.resolve().parent != self.root:
            raise ResultDependencyError(
                "dependency_path_escape", "Dependency database escaped app output"
            )
        connection = sqlite3.connect(self.path, timeout=10, isolation_level=None)
        try:
            connection.execute("PRAGMA synchronous=FULL")
            connection.execute("BEGIN IMMEDIATE")
            connection.execute("""CREATE TABLE IF NOT EXISTS result_dependencies (
                dependent_run_id TEXT NOT NULL,
                source_run_id TEXT NOT NULL,
                candidate_id TEXT NOT NULL,
                content_hash TEXT NOT NULL,
                state TEXT NOT NULL CHECK (state IN ('reserved', 'retained')),
                PRIMARY KEY (dependent_run_id, source_run_id, candidate_id)
            )""")
            connection.execute(
                "CREATE INDEX IF NOT EXISTS dependency_source ON result_dependencies(source_run_id)"
            )
            yield connection
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
        finally:
            connection.close()

    def reserve(
        self,
        dependent_run_id: str,
        sources: Sequence[dict[str, str]],
        *,
        verify_source: Callable[[dict[str, str]], None],
    ) -> None:
        dependent = self._id(dependent_run_id)
        if not sources or len(sources) > 32:
            raise ResultDependencyError(
                "invalid_sources", "Require 1..32 source candidates"
            )
        rows: list[tuple[str, str, str, str]] = []
        for source in sources:
            run_id = self._id(source.get("run_id", ""))
            candidate = source.get("candidate_id", "")
            digest = source.get("content_hash", "")
            if (
                dependent == run_id
                or not candidate
                or len(candidate) > 512
                or not re.fullmatch(r"(?:sha256:)?[0-9a-f]{64}", digest)
            ):
                raise ResultDependencyError(
                    "invalid_source",
                    "Source identity/hash is invalid or self-referencing",
                )
            rows.append((dependent, run_id, candidate, digest))
        if len({row[1:3] for row in rows}) != len(rows):
            raise ResultDependencyError(
                "duplicate_source", "Source candidate is duplicated"
            )
        with self._transaction() as connection:
            if connection.execute(
                "SELECT 1 FROM result_dependencies WHERE dependent_run_id=? LIMIT 1",
                (dependent,),
            ).fetchone():
                raise ResultDependencyError(
                    "reservation_exists",
                    "Composition reservation is immutable; use a new version",
                )
            for source in sources:
                # Version one intentionally disallows nested compositions.
                if connection.execute(
                    "SELECT 1 FROM result_dependencies WHERE dependent_run_id=? LIMIT 1",
                    (source["run_id"],),
                ).fetchone():
                    raise ResultDependencyError(
                        "nested_composition",
                        "Nested composition sources are not supported",
                    )
                verify_source(source)
            connection.executemany(
                "INSERT INTO result_dependencies VALUES (?, ?, ?, ?, 'reserved')", rows
            )

    def retain(self, dependent_run_id: str) -> None:
        with self._transaction() as connection:
            cursor = connection.execute(
                "UPDATE result_dependencies SET state='retained' WHERE dependent_run_id=?",
                (self._id(dependent_run_id),),
            )
            if cursor.rowcount == 0:
                raise ResultDependencyError(
                    "reservation_missing", "No source reservation to retain"
                )

    def release_reservation(self, dependent_run_id: str) -> None:
        with self._transaction() as connection:
            dependent = self._id(dependent_run_id)
            if connection.execute(
                "SELECT 1 FROM result_dependencies WHERE dependent_run_id=? AND state='retained'",
                (dependent,),
            ).fetchone():
                raise ResultDependencyError(
                    "saved_composition",
                    "Saved composition dependencies require explicit result deletion",
                )
            connection.execute(
                "DELETE FROM result_dependencies WHERE dependent_run_id=?", (dependent,)
            )

    def dependents(self, source_run_id: str) -> list[str]:
        with self._transaction() as connection:
            return [
                row[0]
                for row in connection.execute(
                    "SELECT DISTINCT dependent_run_id FROM result_dependencies WHERE source_run_id=? ORDER BY dependent_run_id",
                    (self._id(source_run_id),),
                )
            ]

    @contextmanager
    def deletion_guard(self, run_id: str) -> Iterator[None]:
        with self._transaction() as connection:
            target = self._id(run_id)
            dependents = [
                row[0]
                for row in connection.execute(
                    "SELECT DISTINCT dependent_run_id FROM result_dependencies WHERE source_run_id=? ORDER BY dependent_run_id",
                    (target,),
                )
            ]
            if dependents:
                raise ResultDependencyError(
                    "result_is_referenced",
                    "Result is required by: " + ", ".join(dependents),
                    dependents=dependents,
                )
            yield
            # Release outgoing references only after successful result deletion.
            connection.execute(
                "DELETE FROM result_dependencies WHERE dependent_run_id=?", (target,)
            )
