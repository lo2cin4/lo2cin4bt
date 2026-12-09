"""Dedicated HTTP adapter. Computation stays in the existing FIFO/Rust lane."""

from __future__ import annotations

import json
import sqlite3
from typing import Literal

from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from starlette.background import BackgroundTask
from starlette.concurrency import run_in_threadpool

from app.runtime.composition_benchmarks import CompositionBenchmarks, CompositionBenchmarkError
from runtime_transport import EngineServiceError
from app.runtime.composition_sources import CompositionSourceError
from app.runtime.composition_saved_results import (
    CompositionAnalysisSubmissions,
    SavedCompositionError,
)
from app.runtime.result_package import ResultPackageError
from .composition_queries import CompositionQueries
from .composition_submission import CompositionSubmissionError, CompositionSubmissions


def composition_router(service) -> APIRouter:
    router = APIRouter(prefix="/api/app/compositions")
    views = CompositionQueries(service.registry)
    benchmarks = CompositionBenchmarks(service.registry)
    submissions = CompositionSubmissions(service, views.sources)
    analysis_submissions = CompositionAnalysisSubmissions(service)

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
        except EngineServiceError as exc:
            return JSONResponse(status_code=503, content={"error": {"code": exc.code, "message": str(exc)}})
        except (CompositionSourceError, SavedCompositionError, ResultPackageError, CompositionBenchmarkError) as exc:
            return JSONResponse(
                status_code=getattr(exc, "status", 409),
                content={"error": {"code": exc.code, "message": str(exc)}},
            )
        except (ValueError, OSError, KeyError) as exc:
            return JSONResponse(
                status_code=422,
                content={
                    "error": {"code": "composition_contract", "message": str(exc)}
                },
            )

    @router.get("/benchmarks/catalog")
    def benchmark_catalog():
        return read(benchmarks.imports.catalog)

    @router.get("/benchmarks/sources/{run_id}/selection")
    def benchmark_saved_selection(run_id: str, request: Request, candidate_id: str = Query(..., max_length=256)):
        if request.headers.get("x-lo2cin4bt-read-projection") == "publish":
            return read(lambda: benchmarks.saved_selection_payload(
                views.selection(run_id, candidate_id, publish_read_side=True)
            ))
        return read(lambda: benchmarks.saved_selection(run_id, candidate_id))

    @router.get("/benchmarks/{benchmark_id}/selection")
    def benchmark_selection(benchmark_id: str):
        return read(lambda: benchmarks.imports.selection(benchmark_id))

    @router.post("/benchmarks/import")
    async def benchmark_import(request: Request):
        body = bytearray()
        async for chunk in request.stream():
            body.extend(chunk)
            if len(body) > 12 * 1024 * 1024:
                return JSONResponse(status_code=413, content={"error": {"code": "composition_benchmark_import_budget", "message": "Benchmark envelope exceeds 12MiB"}})
        try:
            package = json.loads(body)
        except (ValueError, UnicodeError):
            return JSONResponse(status_code=400, content={"error": {"code": "composition_benchmark_request_invalid", "message": "Invalid benchmark import JSON"}})
        return await run_in_threadpool(read, lambda: benchmarks.imports.import_package(package))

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
    def selection(run_id: str, request: Request, candidate_id: str = Query(..., max_length=256)):
        return read(lambda: views.selection(
            run_id, candidate_id,
            publish_read_side=request.headers.get("x-lo2cin4bt-read-projection") == "publish",
        ))

    @router.get("/analysis/sources/{run_id}/selection")
    def analysis_selection(run_id: str):
        return read(lambda: views.analysis_selection(run_id))

    @router.post("/analysis")
    async def create_analysis(request: Request):
        body = bytearray()
        async for chunk in request.stream():
            body.extend(chunk)
            if len(body) > 128 * 1024:
                raise HTTPException(413, "Composition analysis request exceeds metadata budget")
        try:
            job = json.loads(body)
        except (ValueError, UnicodeError):
            raise HTTPException(422, "Invalid composition analysis request JSON")
        return await run_in_threadpool(
            read,
            lambda: analysis_submissions.submit(
                job, request.headers.get("Idempotency-Key")
            ),
        )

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

    @router.get("/{run_id}/saved-projection")
    def saved_projection(run_id: str):
        return read(lambda: views.saved_projection(run_id))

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
    def download(
        run_id: str, role: str,
        file_format: Literal["parquet", "csv"] = Query("parquet", alias="format"),
    ):
        if file_format == "csv":
            def csv_response():
                output = views.download_equity_csv(run_id, role)
                return StreamingResponse(
                    iter(lambda: output.read(64 * 1024), b""),
                    media_type="text/csv",
                    headers={"Content-Disposition": f'attachment; filename="{role}.csv"'},
                    background=BackgroundTask(output.close),
                )

            return read(csv_response)
        return read(
            lambda: FileResponse(
                views.download(run_id, role),
                filename=role + ".parquet",
                media_type="application/octet-stream",
            )
        )

    return router
