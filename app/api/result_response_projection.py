"""Publish FastAPI wire responses for verified, committed desktop reads."""

from __future__ import annotations

import hashlib
import io
import json
import os
import re
from datetime import datetime
from pathlib import Path

from fastapi.routing import APIRoute
from starlette.concurrency import run_in_threadpool
from starlette.responses import FileResponse, StreamingResponse

from app.runtime.artifact_coordination import CoordinationError, coordinate
from app.runtime.file_generation import FileGenerations
from app.runtime.result_package import ResultPackageError
from runtime_contracts.windows_path_io import io_path

from .read_side_projection import ReadEvidence, _wire_generation
from .shared_chart_series import SharedChartSeriesStore

SCHEMA = "desktop_result_response.v1"
BODY_SCHEMA = "desktop_result_response_bytes.v1"
MAX_BODY = 64 * 1024 * 1024
_ID = r"[A-Za-z0-9][A-Za-z0-9_.-]{0,254}(?<!\.)"
_CANDIDATE = re.compile(rf"{_ID}:(?:single_backtest|parameter_matrix|walk_forward_analysis|rolling_validation|statanalyser):{_ID}")
_VIEWS = frozenset({
    "perpetual-trade-report", "perpetual-equity-report", "account-benchmark-report",
    "perpetual-benchmark-report", "market-price-reference", "cash-analysis",
    "cash-price-chart", "perpetual-price-chart", "export.csv", "export.raw",
})
_MARKET_VIEWS = frozenset({
    "cash-price-chart", "perpetual-price-chart", "market-price-reference",
    "parameter-matrix", "review-preview", "account-benchmark-report", "perpetual-benchmark-report",
})
_SNAPSHOTS = (
    "run_snapshot.json", "run_config.json", "strategy_run.json", "backtester_config.json",
    "execution_plan.json", "backtest_result_index.json", "cash_matrix_validation.json",
    "cash_ledger_validation.json", "bound_engine_request.json", "market_data_bundle_ref.json",
)
_HEADERS = frozenset({
    "content-type", "content-length", "content-disposition", "last-modified", "etag",
    "accept-ranges", "x-candidate-id", "x-request-id", "x-request-hash",
    "x-artifact-content-hash", "x-artifact-byte-count",
})


def _request_identity(method, path):
    parts = path.removeprefix("/api/app/").split("/")
    if len(parts) < 3 or not re.fullmatch(_ID, parts[1]):
        return None
    family, run, *route = parts
    candidate = None
    if family == "backtests" and method == "GET" and len(route) == 2 and route[1] in _VIEWS:
        candidate, view = route
    elif family == "metrics" and route[:1] == ["parameter-matrix"]:
        if method == "GET" and route == ["parameter-matrix"]:
            view = "parameter-matrix"
        elif method == "POST" and route == ["parameter-matrix", "review-preview"]:
            view = "review-preview"
        elif (
            method == "GET"
            and len(route) in (4, 5)
            and route[1] == "candidates"
            and route[3:] in (["detail"], ["detail", "raw"])
        ):
            candidate, view = route[2], "candidate-detail"
        else:
            return None
    else:
        return None
    if candidate is not None and (len(candidate) > 256 or not _CANDIDATE.fullmatch(candidate)):
        return None
    return run, candidate, view


def _request_query(view, params):
    if view == "cash-analysis":
        return params.get("view", "full")
    if view == "cash-price-chart":
        symbol = params.get("symbol")
        return "" if symbol is None else "=" + symbol
    if view == "parameter-matrix":
        benchmark = params.get("include_benchmark", "true").lower()
        enabled = benchmark in {"1", "true", "on", "yes", "t", "y"}
        return ("1" if enabled else "0") + params.get("projection", "full")
    return ""


def _basis(package, run):
    manifest = package.load_committed(run)
    return {
        "workflow": manifest["workflow"],
        "candidates": manifest["candidates"],
        "records": [row for row in manifest["artifacts"] if row["artifact_type"] not in {SCHEMA, BODY_SCHEMA}],
    }


def _add_bundle(paths, snapshot, package):
    ref = snapshot / "market_data_bundle_ref.json"
    directories = {snapshot / "market_data_bundle"}
    if ref.is_file():
        value = json.loads(Path(io_path(ref)).read_bytes())
        if value.get("manifest_path"):
            directories.add(package._filesystem_path(value["manifest_path"]).parent)
    for directory in directories:
        if not directory.is_relative_to(package.app_root) or directory.resolve() != directory:
            raise ValueError("market data source is redirected")
        for folder, dirs, files in os.walk(io_path(directory)):
            parent = Path(folder).relative_to(io_path(directory))
            for name in dirs:
                child = directory / parent / name
                if child.is_symlink() or child.is_junction():
                    raise ValueError("market data source is redirected")
            paths.update(directory / parent / name for name in files)


def _add_strategy_sources(paths, service, snapshot):
    path = snapshot / "run_snapshot.json"
    if not path.is_file():
        return
    data = json.loads(Path(io_path(path)).read_bytes())
    configs = data.get("resolved_configs") or {}
    contract = (data.get("contract_refs") or {}).get("strategy_contract") or {}
    references = [contract.get("path"), (configs.get("backtester_config") or {}).get("strategy_contract_path")]
    if not (snapshot / "strategy_run.json").is_file():
        references.append((configs.get("run_config") or {}).get("config_path"))
    for reference in references:
        if reference:
            paths.add(service.repo_root / service.registry.result_packages._filesystem_path(reference))


def _add_benchmark_sources(package, run, candidate, basis, add_owner):
    from backtester.SavedBenchmark_backtester import relation_run_id

    relations = [
        package.app_root / row["relative_path"]
        for row in basis["records"]
        if row["artifact_type"] == "tradable_benchmark_account_file.v1"
        and Path(row["relative_path"]).name == "parent_relation.json"
    ]
    canonical = [
        package.app_root / row["relative_path"]
        for row in basis["records"]
        if row["artifact_type"] == "canonical_result_bundle_json"
    ]
    for path in canonical:
        for row in json.loads(Path(io_path(path)).read_bytes())["candidates"]:
            if candidate is not None and row.get("strategy_id") != candidate:
                continue
            validation = (row.get("run_validation") or {}).get("result_validation") or {}
            if validation.get("result_hash"):
                link = relation_run_id(run, row["strategy_id"], validation["result_hash"])
                linked = add_owner(link, optional=True)
                relations.extend(
                    package.app_root / record["relative_path"]
                    for record in linked if record["artifact_type"] == "tradable_benchmark_relation.v1"
                )
    for path in relations:
        relation = json.loads(Path(io_path(path)).read_bytes())
        for owner in {relation["benchmark"].get("run_id"), relation.get("source_run_id")} - {None, run}:
            add_owner(owner)


def _sources(service, run, candidate, view):
    package = service.registry.result_packages
    basis = _basis(package, run)
    if candidate is not None and not any(row["candidate_id"] == candidate for row in basis["candidates"]):
        return None
    root = service.repo_root
    paths = set()
    records = {}

    def add_owner(owner, *, optional=False):
        if not re.fullmatch(_ID, owner):
            raise ValueError("invalid result source owner")
        if owner != run:
            commit = package.commit_path(owner)
            paths.add(commit)
            if optional and not commit.is_file():
                return []
        if not optional:
            locations = service.registry.resolve_run_paths(owner)
            snapshot = locations["snapshot_dir"]
            chart = locations["chart_payload_dir"]
            paths.update((locations["run_registry"], locations["artifact_manifest"]))
            paths.update(snapshot / name for name in _SNAPSHOTS)
            paths.update(chart / name for name in ("metrics_overview_payload.json", "parameter_heatmap_payload.json"))
            if view in _MARKET_VIEWS:
                _add_bundle(paths, snapshot, package)
        owner_records = (basis if owner == run else _basis(package, owner))["records"]
        for record in owner_records:
            path = package.app_root / record["relative_path"]
            if path in records and records[path] != record:
                raise ValueError("conflicting result source")
            records[path] = record
            paths.add(path)
        return owner_records

    seen = set()
    owner = run
    while owner:
        if owner in seen or len(seen) >= 8 or not re.fullmatch(_ID, owner):
            return None
        seen.add(owner)
        add_owner(owner)
        registry = service.registry.load_registry_entry(owner)
        owner = registry.get("parent_run_id")
    if view in {"parameter-matrix", "review-preview"}:
        paths.add(service._parameter_review_templates_path())
        paths.add(service.payloads._mode_registry_path())
        _add_strategy_sources(paths, service, service.registry.resolve_run_paths(run)["snapshot_dir"])
    if view in {"parameter-matrix", "account-benchmark-report", "perpetual-benchmark-report"}:
        _add_benchmark_sources(package, run, candidate, basis, add_owner)
    if len(paths) > 4096 or any(path.resolve() != path for path in paths):
        return None
    evidence = ReadEvidence.capture(root, paths, FileGenerations())
    return (basis, evidence, records) if evidence is not None else None


class CsvProjectionResponse(StreamingResponse):
    def __init__(self, buffer: io.StringIO, **kwargs):
        self._csv_buffer = buffer
        buffer.seek(0)
        super().__init__(buffer, **kwargs)

    @property
    def projection_body(self):
        return self._csv_buffer.getvalue().encode("utf-8")


def _response_bytes(response):
    if isinstance(response, FileResponse):
        stat = os.stat(response.path)
        if stat.st_size > MAX_BODY:
            return None
        response.set_stat_headers(stat)
        body = Path(response.path).read_bytes()
        after = os.stat(response.path)
        return body if (after.st_size, after.st_mtime_ns, after.st_ino) == (
            stat.st_size, stat.st_mtime_ns, stat.st_ino,
        ) else None
    return getattr(response, "projection_body", getattr(response, "body", None))


def _timestamp(view, body, started, records):
    if view not in {"cash-price-chart", "perpetual-price-chart", "parameter-matrix", "review-preview"}:
        return None
    match = re.search(rb'"generated_at":"([^"\\]+)"', body)
    if match is None:
        return None
    generated = match[1].decode("ascii")
    if datetime.fromisoformat(generated).timestamp() < int(started):
        return None
    if view == "parameter-matrix":
        for path, record in records.items():
            if record["artifact_type"] == "parameter_matrix_complete_projection.v1":
                saved = json.loads(Path(io_path(path)).read_bytes())
                if saved["payload"].get("generated_at") == generated:
                    return None
    return [match.start(1), generated]


def _publish(service, identity, key, before, response, started):
    if before is None or response.status_code != 200:
        return
    run, candidate, view = identity
    basis, evidence, records = before
    package = service.registry.result_packages
    body = _response_bytes(response)
    if body is None or len(body) > MAX_BODY:
        return
    stamp = _timestamp(view, body, started, records)
    headers = {name: value for name, value in response.headers.items() if name in _HEADERS}
    if headers.get("x-artifact-content-hash") is not None and (
        headers["x-artifact-content-hash"] != "sha256:" + hashlib.sha256(body).hexdigest()
        or headers.get("x-artifact-byte-count") != str(len(body))
    ):
        return
    if isinstance(response, StreamingResponse) or len(body) >= 1024:
        headers["vary"] = "Accept-Encoding"
    directory = package.app_root / "read_side" / "result_responses" / run
    path = directory / f"{key}.json"
    body_path = directory / f"{key}.bin"
    # Verify other owners outside the primary package lock to preserve the
    # package stripe order when a benchmark or replay belongs to another run.
    current = _sources(service, run, candidate, view)
    if (
        current is None
        or current[0] != basis
        or current[1].paths != evidence.paths
        or current[1].generation != evidence.generation
        or current[2] != records
    ):
        return
    # Authenticate the closed source bytes as well as their filesystem
    # generations. Generation checks then also catch same-size retouches.
    hashes = {}
    files = {}
    for source, entry in zip(evidence.paths, evidence.generation[1], strict=True):
        relative = source.relative_to(evidence.root).as_posix()
        files[relative] = _wire_generation(entry)
        record = records.get(source)
        if entry is None:
            if record is not None:
                return
            continue
        size, content_hash = package._measure_file(source)
        if record is not None and (size, content_hash) != (record["size_bytes"], record["content_hash"]):
            return
        hashes[relative] = content_hash
    with coordinate(package.app_root, run, "package"):
        if (_basis(package, run) != basis or evidence.generation != evidence.plan.read(FileGenerations())
                or directory.resolve() != directory):
            return
        SharedChartSeriesStore.write_json(path, {
            "schema_version": SCHEMA,
            "run_id": run,
            "key": key,
            "basis": basis,
            "files": files,
            "hashes": hashes,
            "headers": headers,
            "stamp": stamp,
        })
        SharedChartSeriesStore._atomic_write(body_path, body)
        package.append_artifacts(run_id=run, artifacts=[
            {"path": str(source), "artifact_type": schema, "schema_version": schema, "row_count": 1}
            for source, schema in ((path, SCHEMA), (body_path, BODY_SCHEMA))
        ])


class ResultProjectionRoute(APIRoute):
    def get_route_handler(self):
        handler = super().get_route_handler()

        async def projected(request):
            if request.headers.get("x-lo2cin4bt-read-projection") != "publish" or "range" in request.headers:
                return await handler(request)
            identity = _request_identity(request.method, request.scope["path"])
            if identity is None:
                return await handler(request)
            raw_query = request.scope["query_string"]
            body = await request.body() if request.method == "POST" else b""
            if len(raw_query) > 4096 or len(body) > 65536:
                return await handler(request)
            if request.method == "POST":
                try:
                    body = json.dumps(
                        json.loads(body), ensure_ascii=False, allow_nan=False, separators=(",", ":"),
                    ).encode()
                except (ValueError, UnicodeError, RecursionError):
                    return await handler(request)
            service = request.app.state.app_service
            query = _request_query(identity[2], request.query_params)
            key = hashlib.sha256(b"\0".join((
                request.method.encode(), request.scope["path"].encode(), query.encode(), body,
            ))).hexdigest()
            before = None
            try:
                before = await run_in_threadpool(_sources, service, *identity)
            except (OSError, ValueError, KeyError, TypeError, CoordinationError, ResultPackageError):
                pass
            started = datetime.now().timestamp()
            response = await handler(request)
            try:
                await run_in_threadpool(_publish, service, identity, key, before, response, started)
            except (OSError, ValueError, KeyError, TypeError, CoordinationError, ResultPackageError):
                pass
            return response

        return projected
