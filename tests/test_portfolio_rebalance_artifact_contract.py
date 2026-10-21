import hashlib
from pathlib import Path
from tempfile import TemporaryDirectory

import pandas as pd

from app.api.metrics_contract_payload import MetricsContractPayloadService
from app.runtime.artifact_store import _ArtifactStoreMixin
from app.runtime.runtime import AppRuntimeService


def test_shared_rebalance_trades_artifact_is_published_to_metrics_explorer() -> None:
    artifact_store = object.__new__(_ArtifactStoreMixin)
    artifact_type, required_pages, optional = artifact_store._classify_artifact(
        Path("rebalance_trades.parquet")
    )

    assert artifact_type == "portfolio_rebalance_trades_parquet"
    assert required_pages == ["metrics_explorer"]
    assert optional is False


def test_candidate_rebalance_package_is_bound_and_readable_by_metrics_projection() -> None:
    run_id = "run-rebalance-artifact-contract"
    candidate_id = "candidate-rebalance-artifact-contract"
    with TemporaryDirectory() as temp_root:
        runtime = AppRuntimeService(Path(temp_root))
        paths = runtime.registry.build_run_paths(run_id)
        artifact = (
            paths["snapshot_dir"]
            / "managed_artifacts"
            / "portfolio"
            / candidate_id
            / "rebalance_trades.parquet"
        )
        artifact.parent.mkdir(parents=True, exist_ok=True)
        pd.DataFrame(
            {
                "Backtest_id": [candidate_id, candidate_id],
                "Trade_turnover": [1.0, 1.0],
                "Allocated_cost": [0.25, 0.5],
            }
        ).to_parquet(artifact, index=False)
        matrix = {
            "rows": [{"backtest_id": candidate_id}],
            "shared_artifact_metadata": {
                "candidate_refs": {
                    candidate_id: {
                        "tables": {
                            "rebalance_trades": {"path": str(artifact)},
                        },
                    },
                },
            },
        }
        results = {"portfolio_matrix_summary": matrix}
        manifest = runtime._build_artifact_manifest(  # noqa: SLF001
            run_id, [artifact]
        )
        runtime._publish_result_package(  # noqa: SLF001
            run_id=run_id,
            workflow="backtest",
            artifacts=[artifact],
            backtest_results=results,
            artifact_manifest=manifest,
        )

        record, resolved = runtime.registry.result_packages.require_candidate_artifact(
            run_id,
            candidate_id,
            ("portfolio_rebalance_trades_parquet",),
        )
        assert resolved == artifact.resolve()
        assert record["candidate_id"] == candidate_id
        assert record["row_count"] == 2
        assert record["content_hash"] == (
            "sha256:" + hashlib.sha256(artifact.read_bytes()).hexdigest()
        )

        contract = MetricsContractPayloadService(runtime.registry)
        projected = contract._portfolio_runs(  # noqa: SLF001
            run_id,
            [{"backtest_id": candidate_id}],
            {},
        )
        assert len(projected[0]["allocation_change_rows"]) == 2
