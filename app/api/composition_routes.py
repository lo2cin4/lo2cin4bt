"""Dedicated HTTP adapter. Computation stays in the existing FIFO/Rust lane."""

from __future__ import annotations

import json
import sqlite3

from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import FileResponse, JSONResponse
from starlette.concurrency import run_in_threadpool

from app.runtime.composition_sources import CompositionSourceError
from app.runtime.result_package import ResultPackageError
from .composition_queries import CompositionQueries
from .composition_submission import CompositionSubmissionError, CompositionSubmissions


def composition_router(service) -> APIRouter:
    router = APIRouter(prefix="/api/app/compositions")
    views = CompositionQueries(service.registry)
    submissions = CompositionSubmissions(service, views.sources)

    def read(action):
        try:
            return action()
        except CompositionSubmissionError as exc:
            return JSONResponse(
                status_code=exc.status,
                content={"error": {"code": exc.code, "message": str(exc)}},
            )
        except sqlite3.Error:
            return JSONResponse(
                status_code=503,
                content={"error": {"code": "composition_submission_storage", "message": "提交紀錄暫時無法讀寫，請保留同一提交稍後重試。"}},
            )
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
        return await run_in_threadpool(
            read, lambda: submissions.submit(job, request.headers.get("Idempotency-Key"))
        )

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
