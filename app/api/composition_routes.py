"""Dedicated HTTP adapter. Computation stays in the existing FIFO/Rust lane."""

from __future__ import annotations

import json
import os
from pathlib import Path
from uuid import uuid4

from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import FileResponse, JSONResponse
from starlette.concurrency import run_in_threadpool

from app.runtime.composition_service import validate_composition_job
from app.runtime.composition_sources import CompositionSourceError
from app.runtime.result_package import ResultPackageError
from .composition_queries import CompositionQueries


def composition_router(service) -> APIRouter:
    router = APIRouter(prefix="/api/app/compositions")
    views = CompositionQueries(service.registry)

    def read(action):
        try:
            return action()
        except (CompositionSourceError, ResultPackageError) as exc:
            return JSONResponse(
                status_code=409,
                content={"error": {"code": exc.code, "message": str(exc)}},
            )
        except (ValueError, OSError, KeyError) as exc:
            return JSONResponse(
                status_code=422,
                content={
                    "error": {"code": "composition_contract", "message": str(exc)}
                },
            )

    @router.get("/catalog")
    def catalog(
        kind: str = "sources",
        q: str = Query("", max_length=200),
        page: int = Query(1, ge=1),
        page_size: int = Query(10, ge=10, le=50),
        include_history: bool = Query(False),
    ):
        return read(
            lambda: views.runs(kind, q, page, page_size, include_history)
        )

    @router.get("/sources/{run_id}/candidates")
    def candidates(
        run_id: str,
        q: str = Query("", max_length=200),
        page: int = Query(1, ge=1),
        page_size: int = Query(10, ge=10, le=50),
    ):
        return read(lambda: views.candidates(run_id, q, page, page_size))

    @router.get("/sources/{run_id}/selection")
    def selection(run_id: str, candidate_id: str = Query(..., max_length=256)):
        return read(lambda: views.selection(run_id, candidate_id))

    def submit(job):
        validate_composition_job(job)
        # Verify selected metadata before queueing; reservation + Rust validation
        # repeats under the shared execution/deletion boundary at execution time.
        for source in job["sources"]:
            identity = source["identity"]
            views.sources.describe(
                identity["run_id"],
                identity["candidate_id"],
                source["weight_bps"],
                expected_identity=identity,
            )
        root = Path(service.repo_root).resolve()
        target = root
        for part in ("workspace", "compositions"):
            target = target / part
            if service.registry.result_packages._is_directory_link(target):
                raise ValueError("Composition config directory cannot be redirected")
            target.mkdir(exist_ok=True)
            if target.resolve() != target:
                raise ValueError("Composition config directory escaped workspace")
        path = target / ("composition-" + uuid4().hex + ".json")
        data = json.dumps(job, ensure_ascii=False, allow_nan=False).encode()
        with path.open("xb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        return service.scheduler.submit_batch("composition", [str(path)])

    @router.post("")
    async def create(request: Request):
        body = bytearray()
        async for chunk in request.stream():
            body.extend(chunk)
            if len(body) > 128 * 1024:
                raise HTTPException(413, "Composition request exceeds metadata budget")
        try:
            job = json.loads(body)
        except (ValueError, UnicodeError):
            raise HTTPException(422, "Invalid composition request JSON")
        return await run_in_threadpool(read, lambda: submit(job))

    @router.get("/{run_id}")
    def overview(run_id: str):
        return read(lambda: views.overview(run_id))

    @router.get("/{run_id}/charts")
    def charts(run_id: str):
        return read(lambda: views.charts(run_id))

    @router.get("/{run_id}/tables/{role}")
    def table(
        run_id: str,
        role: str,
        page: int = Query(1, ge=1),
        page_size: int = Query(10, ge=10, le=50),
    ):
        return read(lambda: views.table_page(run_id, role, page, page_size))

    @router.get("/{run_id}/tables/{role}/download")
    def download(run_id: str, role: str):
        return read(
            lambda: FileResponse(
                views.download(run_id, role),
                filename=role + ".parquet",
                media_type="application/octet-stream",
            )
        )

    return router
