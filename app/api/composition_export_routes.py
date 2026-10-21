"""Stateless composition JSON export endpoints; no per-request files."""
from fastapi import APIRouter
from fastapi.responses import JSONResponse

from app.runtime.composition_sources import CompositionSourceError
from app.runtime.result_package import ResultPackageError
from .composition_exports import CompositionExportError, composition_metric_export


def composition_export_router(service):
    router = APIRouter(prefix='/api/app/compositions')

    def read(run_id, ai=False):
        try:
            payload = composition_metric_export(service.registry, run_id, ai_readable=ai)
            headers = {'Cache-Control': 'no-store'}
            if not ai:
                # Constant download filename: no untrusted identity in HTTP headers.
                headers['Content-Disposition'] = 'attachment; filename="composition-metrics.json"'
            return JSONResponse(payload, headers=headers)
        except CompositionExportError as exc:
            code, status = exc.code, 422
        except (CompositionSourceError, ResultPackageError, OSError):
            code, status = 'composition_export_integrity', 409
        except (ValueError, KeyError, TypeError, OverflowError):
            code, status = 'composition_export_invalid', 422
        return JSONResponse(
            {'error': {'code': code, 'message': '無法讀取完整且已驗證的組合指標；請檢查保存結果及契約版本。'}},
            status_code=status, headers={'Cache-Control': 'no-store'},
        )

    @router.get('/{run_id}/export')
    def export(run_id: str):
        return read(run_id)

    @router.get('/{run_id}/ai-readable')
    def ai_readable(run_id: str):
        return read(run_id, True)

    return router
