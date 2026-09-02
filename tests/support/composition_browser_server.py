"""Isolated browser acceptance server; never touches the user's app outputs."""

from pathlib import Path
import shutil
import tempfile

import uvicorn

from app.api import create_app
from app.api.service import AppAPIService
from app.runtime.composition_service import CompositionService
from tests.test_composition_saved_pipeline import save_source, job_for
from tests.test_candidate_parameter_catalog import publish_catalog


def main():
    repo = Path(__file__).resolve().parents[2]
    with tempfile.TemporaryDirectory(prefix="lo2cin4bt-composition-browser-") as folder:
        root = Path(folder)
        shutil.copytree(repo / "plotter/web/dist", root / "plotter/web/dist")
        AppAPIService._prewarm_rust_batch_services = lambda self: None
        app = create_app(root)
        registry = app.state.app_service.registry
        for run, label, values in [
            ("source-a", "A | Growth fixture | local", [0.0, 0.003, -0.002, 0.001]),
            (
                "source-b",
                "B | Diversifier fixture | local",
                [0.0, -0.001, 0.003, -0.001],
            ),
        ]:
            save_source(registry, run, values * 450)
            registry.write_registry_entry(
                {
                    "run_id": run,
                    "module": "autorunner",
                    "status": "completed",
                    "display_label": label,
                }
            )
        job = job_for(registry, ["source-a", "source-b"])
        job["name"] = "已驗證測試組合"
        result = CompositionService(registry).run(job, lambda *_: None)
        print(f"BROWSER_ACCEPTANCE_RUN={result['run_id']}", flush=True)
        # Catalog-only fixture reproduces real saved compact envelopes. It has
        # declared summary parameters but is deliberately not a runnable source.
        publish_catalog(
            root, [{"long_ma": 120 + i, "short_ma": 20} for i in range(171)]
        )
        uvicorn.run(app, host="127.0.0.1", port=2425, log_level="warning")


if __name__ == "__main__":
    main()
