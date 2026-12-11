"""Verified saved-account inputs and Rust report forwarding. No financial math."""

import copy
import json
from pathlib import Path
import pyarrow.parquet as pq
from backtester.PerpetualBenchmark_backtester import read_relation, _plain, _digest
from backtester.PerpetualResult_backtester import publication_artifacts
from runtime_contracts.windows_path_io import io_path


def load_report(registry, run_id, candidate_id):
    from runtime_transport.rust_core_bridge import (
        run_perpetual_benchmark_report_via_cli,
    )

    store = registry.result_packages
    committed = store.load_committed(run_id)
    if any(
        a["artifact_type"] == "cash_valuation_result.v1"
        and a.get("candidate_id") == candidate_id
        for a in committed["artifacts"]
    ):
        return _load_cash_report(registry, run_id, candidate_id)
    app_root = Path(registry.app_paths["root"])
    root = registry.resolve_run_paths(run_id)["snapshot_dir"] / "managed_artifacts"
    matches = [
        r
        for r in committed["artifacts"]
        if r["artifact_type"] == "tradable_benchmark_account_file.v1"
        and Path(r["relative_path"]).name == "parent_relation.json"
        and r.get("candidate_id") in (None, "", candidate_id)
    ]
    saved_relation = None
    if not matches:
        from backtester.SavedBenchmark_backtester import (
            relation_run_id,
            saved_canonical_path,
        )

        _, primary_path = store.require_candidate_artifact(
            run_id, candidate_id, ("perpetual_backtest_result.v1",)
        )
        canonical_path = saved_canonical_path(registry, run_id)
        candidates = json.loads(
            Path(io_path(canonical_path)).read_text(encoding="utf-8")
        )["candidates"]
        selected = [c for c in candidates if c["strategy_id"] == candidate_id]
        if len(selected) != 1:
            raise ValueError("primary canonical candidate must be unique")
        link = relation_run_id(
            run_id,
            candidate_id,
            selected[0]["run_validation"]["result_validation"]["result_hash"],
        )
        if not store.commit_path(link).exists():
            return dict(
                schema_version="perpetual_benchmark_report.v1",
                run_id=run_id,
                candidate_id=candidate_id,
                available=False,
                reason="tradable_benchmark_not_requested",
                display_points=[],
                market_price_reference_is_tradable=False,
            )
        record, path = store.require_candidate_artifact(
            link, candidate_id, ("tradable_benchmark_relation.v1",)
        )
        store.verify_artifact_path(link, path)
        reference = dict(path=str(path), sha256=record["content_hash"])
        relation = json.loads(Path(io_path(path)).read_text(encoding="utf-8"))
        if relation["primary"]["run_id"] != run_id:
            raise ValueError("benchmark primary run differs")
        saved_relation = relation
    else:
        if len(matches) != 1:
            raise ValueError("benchmark relation must be unique")
        record = matches[0]
        path = app_root / record["relative_path"]
        store.verify_artifact_path(run_id, path)
        reference = dict(path=str(path), sha256=record["content_hash"])
        relation = read_relation(reference, root)
    if relation["primary"]["candidate_id"] != candidate_id:
        raise ValueError("benchmark parent candidate differs")

    def read(path):
        return json.loads(Path(io_path(path)).read_text(encoding="utf-8"))

    accounts = []
    for side in ("primary", "benchmark"):
        binding = relation[side]
        account_run = binding.get("run_id", run_id)
        account_root = (
            registry.resolve_run_paths(account_run)["snapshot_dir"]
            / "managed_artifacts"
        )
        native_path = _plain(binding["native_result_path"])
        native_path.relative_to(_plain(account_root))
        store.verify_artifact_path(account_run, native_path)
        native = read(native_path)
        owner = native_path.parent
        if side == "benchmark":
            store.verify_artifact_path(account_run, owner / "mandatory_validation.json")
            store.verify_artifact_path(
                account_run, owner / "bound_benchmark_request.json"
            )
            report = read(owner / "mandatory_validation.json")
            request = read(owner / "bound_benchmark_request.json")
        else:
            from backtester.SavedBenchmark_backtester import saved_canonical_path

            canonical_path = saved_canonical_path(registry, run_id)
            candidates = read(canonical_path)["candidates"]
            selected = [c for c in candidates if c["strategy_id"] == candidate_id]
            if len(selected) != 1:
                raise ValueError("canonical primary owner differs")
            report = selected[0]["run_validation"]["result_validation"]
            collections = [
                a
                for a in committed["artifacts"]
                if a["artifact_type"] == "engine_request_collection.v2"
            ]
            local = [
                a
                for a in collections
                if (app_root / a["relative_path"]).parent == owner
            ]
            chosen = local or collections
            if len(chosen) != 1:
                raise ValueError("indexed primary request collection must be unique")
            request_path = app_root / chosen[0]["relative_path"]
            store.verify_artifact_path(run_id, request_path)
            requests = read(request_path)
            selected = [
                r
                for r in requests
                if r["strategy"]["strategy_id"] == candidate_id
                and r["request_hash"] == binding["request_hash"]
            ]
            if len(selected) != 1:
                raise ValueError("one primary request required")
            request = selected[0]
        publication_artifacts(native, report, owner.parent)
        if (
            native["candidate_id"] != binding["candidate_id"]
            or native["request_hash"] != binding["request_hash"]
            or request["request_hash"] != binding["request_hash"]
            or report["result_hash"] != binding["result_hash"]
            or native["source_bundle_id"]
            != (relation.get("source_contract") or {}).get(side, relation)[
                "source_bundle_id"
            ]
            or native["source_content_hash"]
            != (relation.get("source_contract") or {}).get(side, relation)[
                "source_content_hash"
            ]
            or request["workflow"]["window"] != relation["window"]
        ):
            raise ValueError(
                "benchmark native/request/validation/source/window binding differs"
            )
        if (
            native["execution_spec"]
            != request["simulation"]["perpetual_execution_spec"]
        ):
            raise ValueError("native financial terms differ from validated request")
        terms = copy.deepcopy(native["execution_spec"])
        identity = terms["account"]["identity"]
        for key in ("candidate_id", "execution_id", "strategy_id"):
            identity.pop(key)
        terms["fill_model"] = request["simulation"]["fill_model"]
        if saved_relation or relation.get("source_contract"):
            from backtester.SavedBenchmark_backtester import financial_terms

            if relation.get("source_contract"):
                from backtester.InitialHoldBenchmark_backtester import comparison_terms

                terms = comparison_terms(request)
            else:
                terms = financial_terms(request)
        else:
            terms["data_requirements"] = request["data_requirements"]
        # Native score timing must exist and agree, not inferred from fills.
        timing = native["summary"].get("display_timing") or {}
        keys = (
            "effective_score_start",
            "effective_score_end",
            "history_start",
            "mode",
            "timing_source",
            "timing_scope",
        )
        if any(timing.get(k) is None for k in keys):
            raise ValueError("formal account timing unavailable")
        ref = native["artifacts"]["perpetual_valuation_series"]
        valuation = _plain(ref["path"])
        if _digest(valuation) != ref["sha256"]:
            raise ValueError("valuation hash differs")
        parquet = pq.ParquetFile(io_path(valuation))
        if parquet.metadata.num_rows != ref["row_count"] or ref["row_count"] > 200_000:
            raise ValueError("valuation count/budget differs")
        rows = []
        for batch in parquet.iter_batches(
            batch_size=4096,
            columns=[
                "Backtest_id",
                "observation_time_ns",
                "session_label",
                "opening_equity_anchor",
                "equity_atoms",
            ],
        ):
            for row in batch.to_pylist():
                if row.pop("Backtest_id") != binding["candidate_id"]:
                    raise ValueError("valuation candidate differs")
                rows.append(row)
        if len(rows) != ref["row_count"]:
            raise ValueError("full valuation count differs")
        accounts.append(
            dict(
                candidate_id=native["candidate_id"],
                request_hash=native["request_hash"],
                result_hash=report["result_hash"],
                source_bundle_id=native["source_bundle_id"],
                source_content_hash=native["source_content_hash"],
                terms=terms,
                window=(
                    dict(
                        requested=relation["window"],
                        formal={
                            k: timing[k]
                            for k in (
                                "effective_score_start",
                                "effective_score_end",
                                "history_start",
                            )
                        },
                    )
                    if saved_relation or relation.get("source_contract")
                    else dict(
                        requested=relation["window"],
                        formal={k: timing[k] for k in keys},
                    )
                ),
                performance=native["summary"]["performance"],
                valuations=rows,
            )
        )
    payload = dict(
        run_id=run_id,
        relation_hash=reference["sha256"],
        primary=accounts[0],
        benchmark=accounts[1],
    )
    if relation.get("source_contract"):
        payload["source_contract"] = relation["source_contract"]
    response = run_perpetual_benchmark_report_via_cli(payload, timeout=30)
    expected = dict(
        schema_version="perpetual_benchmark_report.v1",
        run_id=run_id,
        candidate_id=candidate_id,
        benchmark_candidate_id=accounts[1]["candidate_id"],
        relation_hash=reference["sha256"],
        primary_request_hash=accounts[0]["request_hash"],
        benchmark_request_hash=accounts[1]["request_hash"],
        primary_result_hash=accounts[0]["result_hash"],
        benchmark_result_hash=accounts[1]["result_hash"],
        source_content_hash=relation["source_content_hash"],
        valuation_count=len(accounts[0]["valuations"]),
    )
    if (
        not isinstance(response, dict)
        or any(response.get(k) != v for k, v in expected.items())
        or not isinstance(response.get("display_points"), list)
        or len(response["display_points"]) > 2000
        or len(json.dumps(response, allow_nan=False).encode()) > 512 * 1024
    ):
        raise ValueError("Rust benchmark response identity/shape/budget differs")
    account_terms = (
        accounts[0]["terms"]["perpetual_execution_spec"]
        if relation.get("source_contract")
        else (
            accounts[0]["terms"]["execution_spec"]
            if saved_relation
            else accounts[0]["terms"]
        )
    )["account"]
    response["pair_contract"] = dict(
        currency=account_terms["identity"]["base_currency"],
        money_scale=account_terms["scales"]["money_scale"],
        window=accounts[0]["window"],
        valuation_alignment="complete_one_for_one_no_interpolation",
        validation="mandatory_native_reports_and_committed_file_sha_rechecked",
        benchmark_metrics_source="validated_native_benchmark_summary.performance",
        sample_basis="all_native_valuation_rows_including_opening_anchor",
    )
    if len(json.dumps(response, allow_nan=False).encode()) > 512 * 1024:
        raise ValueError("benchmark report response budget exceeded")
    if relation.get("source_contract"):
        response["pair_contract"].update(
            source_contract=relation["source_contract"],
            benchmark_holdings=relation["declaration"]["weights"],
            execution_policy=relation["declaration"]["execution_policy"],
        )
    return response


def _normalize_cash_opening_anchors(accounts, references, formal_session):
    """Canonicalize only a proved nonfinancial cash anchor; NAV clocks stay exact."""
    import pyarrow as pa

    a, b = (account["valuations"] for account in accounts)
    keys = ("observation_time_ns", "session_label", "opening_equity_anchor")
    if (
        len(a) != len(b)
        or len(a) < 2
        or not all(all(x[k] == y[k] for k in keys) for x, y in zip(a[1:], b[1:]))
        or any(
            a[0][k] != b[0][k]
            for k in ("observation_time_ns", "equity_atoms", "opening_equity_anchor")
        )
        or a[0]["opening_equity_anchor"] is not True
        or any(rows[1]["session_label"] != formal_session for rows in (a, b))
    ):
        raise ValueError(
            "cash benchmark formal valuation timestamps differ; no interpolation allowed"
        )
    for rows, reference in zip((a, b), references):
        if (
            not isinstance(reference, dict)
            or reference.get("kind") != "initial_cash_reference"
            or reference.get("financial_valuation") is not False
            or reference.get("trade") is not False
            or reference.get("session_label") != rows[0]["session_label"]
            or rows[0]["session_label"] > formal_session
        ):
            raise ValueError("cash benchmark opening anchor evidence differs")
        stamp = (
            pa.array([reference["timestamp"]])
            .cast(pa.timestamp("ns", tz="UTC"))
            .cast(pa.int64())[0]
            .as_py()
        )
        if str(stamp) != rows[0]["observation_time_ns"]:
            raise ValueError("cash benchmark opening anchor time differs")
    original = copy.deepcopy(references)
    for rows in (a, b):
        rows[0]["session_label"] = formal_session
    return dict(
        policy="nonfinancial_opening_cash_anchor_formal_session.v1",
        formal_session=formal_session,
        original_opening_references=dict(zip(("primary", "benchmark"), original)),
    )


def _verified_cash_relation(registry, run_id, candidate_id, *, verified_baselines=None, common_inputs=None):
    """Validate the committed cash relation and both account bindings without projection."""
    from backtester.SavedBenchmark_backtester import (
        _prepare_saved_cash,
        relation_run_id,
        _verify_baseline,
        financial_terms,
        _verified_shared_json,
    )
    def read(path):
        return json.loads(Path(io_path(path)).read_text(encoding="utf-8"))

    store = registry.result_packages
    snapshot = registry.resolve_run_paths(run_id)["snapshot_dir"]
    canonical = snapshot / "canonical_result_bundle.json"
    canonical_data = _verified_shared_json(store, run_id, canonical, common_inputs)
    selected = [
        c for c in canonical_data["candidates"] if c["strategy_id"] == candidate_id
    ]
    if len(selected) != 1:
        raise ValueError("cash benchmark primary must be unique")
    result_hash = selected[0]["run_validation"]["result_validation"]["result_hash"]
    link = relation_run_id(run_id, candidate_id, result_hash)
    if not store.commit_path(link).exists():
        return None
    record, path = store.require_candidate_artifact(
        link, candidate_id, ("tradable_benchmark_relation.v1",)
    )
    store.verify_artifact_path(link, path)
    relation = read(path)
    plan = _prepare_saved_cash(
        registry,
        run_id,
        candidate_id,
        relation["declaration"],
        relation.get("source_run_id"),
        derive=False,
        common_inputs=common_inputs,
    )
    if relation["primary"] != plan["primary"] or relation["window"] != plan["window"]:
        raise ValueError("cash benchmark primary relation differs")
    binding = relation["benchmark"]
    owner = Path(binding["native_result_path"]).parent
    request_path = owner / "bound_benchmark_request.json"
    store.verify_artifact_path(binding["run_id"], request_path)
    baseline_request = read(request_path)
    from backtester.InitialHoldBenchmark_backtester import comparison_terms

    benchmark_source = (relation.get("source_contract") or {}).get(
        "benchmark", relation
    )
    plan.update(
        terms=financial_terms(baseline_request),
        comparison_terms=comparison_terms(plan["primary_request"]),
        source_bundle_id=benchmark_source["source_bundle_id"],
        source_content_hash=benchmark_source["source_content_hash"],
    )
    plan.update(
        request=baseline_request,
        baseline_run_id=binding["run_id"],
        output_root=str(
            registry.app_paths["root"]
            / "run_snapshots"
            / binding["run_id"]
            / "managed_artifacts"
            / "benchmark_accounts"
        ),
    )
    baseline_key = json.dumps({
        "binding": binding,
        **{key: plan[key] for key in ("request", "account_kind", "baseline_run_id", "output_root",
                                      "terms", "comparison_terms", "source_bundle_id", "source_content_hash")},
    }, sort_keys=True, separators=(",", ":"))
    if verified_baselines is None or baseline_key not in verified_baselines:
        _verify_baseline(registry, binding, plan)
        if verified_baselines is not None:
            verified_baselines.add(baseline_key)
    return relation, plan, baseline_request, record, result_hash


def _load_cash_report(registry, run_id, candidate_id):
    """Read exact saved cash NAVs; the existing Rust pair projector owns statistics."""
    from backtester.SavedBenchmark_backtester import financial_terms
    from runtime_transport.rust_core_bridge import run_perpetual_benchmark_report_via_cli
    import pyarrow as pa

    def read(path):
        return json.loads(Path(io_path(path)).read_text(encoding="utf-8"))

    verified = _verified_cash_relation(registry, run_id, candidate_id)
    if verified is None:
        return dict(schema_version="perpetual_benchmark_report.v1", run_id=run_id,
                    candidate_id=candidate_id, available=False,
                    reason="tradable_benchmark_not_requested", display_points=[],
                    market_price_reference_is_tradable=False)
    relation, plan, baseline_request, record, result_hash = verified
    binding = relation["benchmark"]
    store = registry.result_packages
    from backtester.InitialHoldBenchmark_backtester import comparison_terms

    accounts = []
    cash_meta = []
    opening_references = []
    for side in ("primary", "benchmark"):
        bound = relation[side]
        account_run = bound["run_id"]
        native_path = Path(bound["native_result_path"])
        store.verify_artifact_path(account_run, native_path)
        native = read(native_path)
        if side == "primary":
            request = plan["primary_request"]
            performance_path = Path(plan["primary_performance_path"])
        else:
            request = baseline_request
            _, performance_path = store.require_candidate_artifact(
                account_run, bound["candidate_id"], ("cash_performance.v1",)
            )
        store.verify_artifact_path(account_run, performance_path)
        performance = read(performance_path)
        if (
            performance["result_hash"] != bound["result_hash"]
            or performance["request_hash"] != bound["request_hash"]
            or performance["source_content_hash"]
            != (relation.get("source_contract") or {}).get(side, relation)[
                "source_content_hash"
            ]
            or native["request_hash"] != bound["request_hash"]
            or native["candidate_id"] != bound["candidate_id"]
            or native["source_bundle_id"]
            != (relation.get("source_contract") or {}).get(side, relation)[
                "source_bundle_id"
            ]
            or native["source_content_hash"]
            != (relation.get("source_contract") or {}).get(side, relation)[
                "source_content_hash"
            ]
            or (
                (comparison_terms(request) != plan["comparison_terms"])
                if relation.get("source_contract")
                else (financial_terms(request) != plan["terms"])
            )
        ):
            raise ValueError("cash benchmark account binding differs")
        curve_path = Path(performance["equity_curve"]["path"])
        _unused_curve_record = store.verify_artifact_path(account_run, curve_path)
        nav_hash = native["artifacts"]["valuation_series"]["sha256"]
        refs = [
            a
            for a in store.load_committed(account_run)["artifacts"]
            if a["content_hash"].removeprefix("sha256:") == nav_hash
        ]
        if len(refs) != 1 or performance["nav_source_sha256"] != nav_hash:
            raise ValueError("cash benchmark exact NAV source differs")
        nav_path = registry.app_paths["root"] / refs[0]["relative_path"]
        store.verify_artifact_path(account_run, nav_path)
        if (
            performance.get("projection_policy")
            != "opening_cash_then_exact_raw_close_nav.v1"
            or performance.get("opening_cash_atoms") is None
        ):
            raise ValueError("cash benchmark formal opening anchor unavailable")
        curve = pq.read_table(
            io_path(curve_path), columns=["Time", "Session_label", "Backtest_id"]
        )
        nav = pq.read_table(
            io_path(nav_path), columns=["event_time_ns", "nav_atoms", "currency"]
        )
        count = int(native["observed_mark_count"])
        if curve.num_rows != count + 1 or nav.num_rows != count or count + 1 > 200000:
            raise ValueError("cash benchmark complete NAV count differs")
        times = (
            curve["Time"]
            .cast(pa.timestamp("ns", tz="UTC"))
            .cast(pa.int64())
            .to_pylist()
        )
        labels = curve["Session_label"].to_pylist()
        if set(curve["Backtest_id"].to_pylist()) != {bound["candidate_id"]}:
            raise ValueError("cash curve candidate differs")
        rows = [
            dict(
                observation_time_ns=str(times[0]),
                session_label=labels[0],
                opening_equity_anchor=True,
                equity_atoms=performance["opening_cash_atoms"],
            )
        ]
        for i, row in enumerate(nav.to_pylist(), 1):
            if (
                str(times[i]) != row["event_time_ns"]
                or row["currency"] != performance["currency"]
            ):
                raise ValueError("cash exact NAV timestamps differ")
            rows.append(
                dict(
                    observation_time_ns=row["event_time_ns"],
                    session_label=labels[i],
                    opening_equity_anchor=False,
                    equity_atoms=row["nav_atoms"],
                )
            )
        if rows[-1]["equity_atoms"] != native["final_nav_atoms"]:
            raise ValueError("cash terminal NAV differs")
        accounts.append(
            dict(
                candidate_id=bound["candidate_id"],
                request_hash=bound["request_hash"],
                result_hash=bound["result_hash"],
                source_bundle_id=native["source_bundle_id"],
                source_content_hash=native["source_content_hash"],
                terms=plan.get("comparison_terms", plan["terms"]),
                window=relation["window"],
                performance=performance["metrics"],
                valuations=rows,
            )
        )
        cash_meta.append(
            dict(
                currency=performance["currency"], money_scale=performance["money_scale"]
            )
        )
        opening_references.append(performance.get("opening_reference"))
    aligned = len(accounts[0]["valuations"]) == len(accounts[1]["valuations"]) and all(
        all(
            a[k] == b[k]
            for k in ("observation_time_ns", "session_label", "opening_equity_anchor")
        )
        for a, b in zip(accounts[0]["valuations"], accounts[1]["valuations"])
    )
    if cash_meta[0] != cash_meta[1]:
        raise ValueError("cash benchmark currency/money scale differs")
    anchor_normalization = None
    if not aligned and relation.get("source_contract"):
        anchor_normalization = _normalize_cash_opening_anchors(
            accounts, opening_references, relation["window"]["start"][:10]
        )
        aligned = True
    if not aligned:
        return dict(
            schema_version="perpetual_benchmark_report.v1",
            run_id=run_id,
            candidate_id=candidate_id,
            available=True,
            benchmark_kind="tradable_buy_and_hold_account",
            reason="relative_statistics_unavailable_valuation_alignment",
            benchmark_metrics=accounts[1]["performance"],
            display_points=[],
            market_price_reference_is_tradable=False,
        )
    payload = dict(
        run_id=run_id,
        relation_hash=record["content_hash"],
        primary=accounts[0],
        benchmark=accounts[1],
    )
    if relation.get("source_contract"):
        payload["source_contract"] = relation["source_contract"]
    response = run_perpetual_benchmark_report_via_cli(payload, timeout=30)
    expected = dict(
        run_id=run_id,
        candidate_id=candidate_id,
        benchmark_candidate_id=binding["candidate_id"],
        primary_request_hash=relation["primary"]["request_hash"],
        benchmark_request_hash=binding["request_hash"],
        primary_result_hash=result_hash,
        benchmark_result_hash=binding["result_hash"],
        relation_hash=record["content_hash"],
        source_content_hash=relation["source_content_hash"],
        valuation_count=len(accounts[0]["valuations"]),
    )
    if (
        any(response.get(k) != v for k, v in expected.items())
        or len(json.dumps(response, allow_nan=False).encode()) > 512 * 1024
    ):
        raise ValueError("cash Rust benchmark response identity/budget differs")
    response["pair_contract"] = dict(
        **cash_meta[0],
        window=relation["window"],
        valuation_alignment="complete_one_for_one_no_interpolation",
        validation="mandatory_native_reports_and_committed_file_sha_rechecked",
        benchmark_metrics_source="validated_native_cash_performance.metrics",
        sample_basis="all_native_valuation_rows_including_opening_anchor",
    )
    if anchor_normalization:
        response["pair_contract"]["opening_anchor_normalization"] = anchor_normalization
    if relation.get("source_contract"):
        response["pair_contract"].update(
            source_contract=relation["source_contract"],
            benchmark_holdings=relation["declaration"]["weights"],
            execution_policy=relation["declaration"]["execution_policy"],
        )
    return response
