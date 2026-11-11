"""Display-only cash OHLC/fills, bound to committed results and a sealed source."""

import hashlib
import json
import math
import re
import struct
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq
import pyarrow as pa

from runtime_contracts.windows_path_io import io_path, read_text
from .cash_financial_detail_contract import CashFinancialDetailError


class CashPriceChartContract:
    MAX_SOURCE_ROWS = 250_000
    MAX_BYTES = 2 * 1024 * 1024

    def __init__(self, service):
        self.service = service

    @staticmethod
    def _validate_restored_source(source, expected):
        if (
            not isinstance(source, dict)
            or any(source.get(k) != v for k, v in expected.items())
            or not isinstance(source.get("bars"), list)
            or not 0 < len(source["bars"]) <= 2000
            or sum(bar["source_row_count"] for bar in source["bars"])
            != expected["original_bar_count"]
        ):
            raise ValueError("Rust restored price source identity differs")

    @staticmethod
    def _stock_basis_unavailable_reason(row):
        if row["source_basis"] != "provider_split_adjusted":
            return "unsupported_price_basis"
        if not isinstance(row["stock_splits"], (int, float)) or not math.isfinite(
            row["stock_splits"]
        ):
            return "unsupported_price_basis"
        if row["stock_splits"] != 0:
            return "stock_split_price_chart_not_supported"
        return None

    @staticmethod
    def _hash(path):
        digest = hashlib.sha256()
        with open(io_path(path), "rb") as handle:
            for block in iter(lambda: handle.read(1024 * 1024), b""):
                digest.update(block)
        return digest.hexdigest()

    @staticmethod
    def _rows_with_exact_times(batch):
        times = {
            key: batch.column(batch.schema.get_field_index(key))
            .cast(pa.timestamp("ns", tz="UTC"))
            .cast(pa.int64())
            .to_pylist()
            for key in ("event_timestamp", "available_timestamp")
            if key in batch.schema.names
        }
        for index, row in enumerate(batch.drop_columns(list(times)).to_pylist()):
            for key, values in times.items():
                if type(values[index]) is not int:
                    raise ValueError("source time must be exact nanoseconds")
                row["_" + key + "_ns"] = values[index]
            yield row

    @staticmethod
    def _same_row(execution, evidence):
        return all(
            execution[left] == evidence[right]
            for left, right in (
                ("symbol", "symbol"),
                ("session_label", "session_label"),
                ("_event_timestamp_ns", "_event_timestamp_ns"),
                ("_available_timestamp_ns", "_available_timestamp_ns"),
                ("execution_stream_id", "stream_id"),
            )
        )

    @staticmethod
    def _coinbase_raw_quote(row, evidence, stream):
        from dataloader.cash_execution_evidence import _atoms_from_float

        if (
            not CashPriceChartContract._same_row(row, evidence)
            or evidence["instrument_id"] != row["symbol"]
            or evidence["raw_price_source_identity"]
            != f"{stream['connector_id']}:{row['symbol']}:raw_daily"
            or evidence["price_basis"] != "raw_tradable"
            or evidence["corporate_action_status"] != "none"
        ):
            raise ValueError("Coinbase raw quote identity differs")
        for field in ("open", "close"):
            atoms = _atoms_from_float(
                row[field],
                scale=evidence["price_scale"],
                increment=evidence["price_increment"],
                field=field,
                positive=True,
            )
            if atoms != evidence[field + "_price_atoms"]:
                raise ValueError("Coinbase raw quote price differs")
        return dict(
            symbol=row["symbol"],
            session_label=row["session_label"],
            **{
                "quote_" + field: row[field]
                for field in ("open", "high", "low", "close")
            },
        )

    def load(self, run_id, candidate_id, symbol=None):
        try:
            return self._load(run_id, candidate_id, symbol)
        except CashFinancialDetailError:
            raise
        except Exception as exc:
            raise CashFinancialDetailError(
                "cash_price_chart_invalid", str(exc)
            ) from exc

    def _load(self, run_id, candidate_id, symbol=None):
        from dataloader.market_data_bundle import (
            MarketDataBundleV3,
            validate_market_data_bundle_v3_replay,
        )
        from runtime_transport.rust_core_bridge import (
            run_plot_bundle_via_cli,
            run_cash_price_source_via_cli,
        )

        service = self.service
        package = service.registry.result_packages
        snapshot = service.registry.resolve_run_paths(run_id)["snapshot_dir"].resolve()
        cash = service._cash_ledger_projection(run_id, candidate_id)
        if cash is None:
            raise ValueError("one validated cash candidate is required")
        if cash["validation"].get("cash_ledger_status") == "no_trade" and not any(
            item.get("artifact_type") == "cash_financial_events.v1"
            for item in cash["validation"].get("artifacts", [])
        ):
            return dict(available=False, reason="no_trade_price_route_not_verified")
        # Price availability is independent of a performance report. Bind the
        # committed native validation and ledger/valuation identities directly.
        identity = cash["candidate"]["cash_valuation"]
        if (
            identity.get("candidate_id") != candidate_id
            or cash["validation"].get("run_id") != run_id
            or cash["validation"].get("candidate_id") != candidate_id
            or any(
                identity.get(k) != cash["validation"].get(k)
                for k in ("source_bundle_id", "source_content_hash")
            )
            or any(
                not re.fullmatch("[a-f0-9]{64}", str(identity.get(k, "")))
                for k in ("request_hash", "source_content_hash")
            )
        ):
            raise ValueError("cash ledger/source identity differs")
        sources, refs = [], []

        def artifact(path):
            path = Path(path)
            path.resolve().relative_to(snapshot)
            record = package.verify_artifact_path(run_id, path)
            sources.append(record["content_hash"].removeprefix("sha256:"))
            refs.append(path.relative_to(snapshot).as_posix())
            return record

        canonical_path = snapshot / "canonical_result_bundle.json"
        artifact(canonical_path)
        canonical = json.loads(read_text(canonical_path, encoding="utf-8"))
        if (
            canonical.get("artifact_type") != "cash_spot_bundle"
            or canonical.get("validation", {}).get("status") != "valid"
        ):
            raise ValueError("cash canonical validation unavailable")
        matches = [
            n for n in canonical["candidates"] if n["strategy_id"] == candidate_id
        ]
        if len(matches) != 1:
            raise ValueError("cash native candidate is not unique")
        native = matches[0]
        report = native["run_validation"]["result_validation"]
        if (
            native.get("result_type") != "cash_spot"
            or report["status"] != "valid"
            or report["result_hash"] not in canonical["result_hashes"]
            or any(
                native[k] != identity[k]
                for k in ("request_hash", "source_bundle_id", "source_content_hash")
            )
        ):
            raise ValueError("cash native identity differs")
        # WFA children bind the parent's sealed source through the committed reference.
        bundle_id, source_hash = (
            identity["source_bundle_id"],
            identity["source_content_hash"],
        )
        if bundle_id != "mdbv3-sha256-" + source_hash:
            raise ValueError("invalid sealed identity")
        from backtester.SavedBenchmark_backtester import _cash_wfa_parent_manifest
        parent_manifest = _cash_wfa_parent_manifest(service.registry, package, run_id, native, snapshot)
        source_root = snapshot
        source_prefix = ""
        if parent_manifest is not None:
            parent_id = service.registry.load_registry_entry(run_id)["parent_run_id"]
            source_root = Path(io_path(service.registry.resolve_run_paths(parent_id)["snapshot_dir"])).resolve()
            manifest_path = parent_manifest
            source_prefix = f"wfa-parent:{parent_id}/"
        else:
            manifest_path = snapshot / "market_data_bundle" / bundle_id / "manifest.json"
        manifest_path.resolve().relative_to(source_root)
        if (
            Path(io_path(manifest_path)).is_symlink()
            or Path(io_path(manifest_path.parent)).is_symlink()
        ):
            raise ValueError("sealed source cannot be a symlink")
        ref = json.loads(
            read_text(source_root / "market_data_bundle_ref.json", encoding="utf-8")
        )
        entry = service.registry.load_registry_entry(parent_id if parent_manifest is not None else run_id)
        if (
            ref["bundle_id"] != bundle_id
            or ref["content_hash"] != source_hash
            or entry["market_data_bundle_id"] != bundle_id
            or entry["market_data_bundle_hash"] != source_hash
        ):
            raise ValueError("registry/source reference identity differs")
        bundle = MarketDataBundleV3.open(io_path(manifest_path))
        manifest = bundle.read_manifest()
        if (
            manifest["bundle_id"] != bundle_id
            or manifest["seal"]["content_hash"] != source_hash
        ):
            raise ValueError("sealed identity differs")
        def verify_source_replay():
            replay = validate_market_data_bundle_v3_replay(
                manifest, Path(io_path(manifest_path.parent)), batch_rows=200, timeout=30
            )
            if replay.get("status") != "pass" or replay.get("content_hash") != source_hash:
                raise ValueError("sealed replay did not verify source")

        sources.extend([source_hash, self._hash(manifest_path)])
        refs.append(source_prefix + manifest_path.relative_to(source_root).as_posix())

        def table(name):
            descriptor = manifest["tables"][name]
            relative = Path(descriptor["path"])
            if relative.is_absolute() or ".." in relative.parts:
                raise ValueError("source table path escapes seal")
            path = manifest_path.parent / relative
            path.resolve().relative_to(manifest_path.parent.resolve())
            if Path(io_path(path)).is_symlink():
                raise ValueError("source table cannot be symlink")
            parquet = pq.ParquetFile(io_path(path))
            if (
                parquet.metadata.num_rows != descriptor["row_count"]
                or parquet.metadata.num_rows > self.MAX_SOURCE_ROWS
            ):
                raise ValueError("source table row count/budget differs")
            sources.append(self._hash(path))
            refs.append(source_prefix + path.relative_to(source_root).as_posix())
            for batch in parquet.iter_batches(batch_size=200):
                yield from self._rows_with_exact_times(batch)

        stream = manifest["execution_stream"]
        coinbase_raw = (
            stream.get("provider_id") == "coinbase"
            and stream.get("connector_id") == "coinbase_rust_v1"
            and stream.get("price_basis") == "raw"
        )
        required = {"execution_rows", "cash_execution_evidence"}
        if not coinbase_raw:
            required.add("stock_basis_action_evidence")
        if not required <= set(manifest["tables"]):
            verify_source_replay()
            return dict(available=False, reason="unsupported_price_basis")
        if stream["timestamp_semantics"] != dict(
            timestamp_convention="bar_close",
            interval_boundary="left_open_right_closed",
            availability_policy="bar_close",
        ):
            verify_source_replay()
            return dict(available=False, reason="unsupported_price_basis")
        selected_symbol = symbol or sorted(stream["symbols"])[0]
        if selected_symbol not in stream["symbols"]:
            raise ValueError("requested price instrument is not in the verified source")
        executions, evidence, quotes = {}, {}, {}
        selected_basis_reason = None
        for row in table("execution_rows"):
            key = row["source_row_id"]
            if key in executions:
                raise ValueError("duplicate execution source_row_id")
            executions[key] = row
        for row in table("cash_execution_evidence"):
            key = row["source_row_id"]
            if key in evidence:
                raise ValueError("duplicate cash source_row_id")
            evidence[key] = row
        if coinbase_raw:
            quotes = {
                key: self._coinbase_raw_quote(row, evidence[key], stream)
                for key, row in executions.items()
                if key in evidence
            }
        else:
            # No implicit provider/share-unit transform. All evidence for the selected
            # instrument, including its tail, must prove the no-split policy.
            for row in table("stock_basis_action_evidence"):
                reason = self._stock_basis_unavailable_reason(row)
                if reason and row["symbol"] == selected_symbol:
                    selected_basis_reason = reason
                if row["evidence_scope"] == "execution_parent":
                    key = row["source_row_id"]
                    if key in quotes:
                        raise ValueError("duplicate stock execution_parent")
                    quotes[key] = row
        if (
            set(executions) != set(evidence)
            or set(executions) != set(quotes)
            or not executions
        ):
            raise ValueError("source_row_id sets differ")
        valuation = service.cash_valuation_detail_contract.load_page(
            run_id, candidate_id
        )
        if any(
            valuation.get(k) != identity.get(k)
            for k in (
                "candidate_id",
                "request_hash",
                "source_bundle_id",
                "source_content_hash",
                "currency",
            )
        ):
            raise ValueError("verified valuation identity differs")
        first, last = valuation["window_start"], valuation["window_end"]
        sessions = service.perpetual_detail_contract._chart_sessions(
            manifest,
            manifest_path.parent,
            {"history_start": first, "start": first, "end": last},
        )
        session_descriptor = manifest["tables"]["session_windows"][
            stream["session_window_table"]
        ]
        session_path = manifest_path.parent / session_descriptor["path"]
        sources.append(self._hash(session_path))
        refs.append(source_prefix + session_path.relative_to(source_root).as_posix())
        source_session_labels = sorted(
            {row["session_label"] for row in executions.values()}
        )
        executions = {
            k: r for k, r in executions.items() if first <= r["session_label"] <= last
        }
        instruments = {row["symbol"] for row in executions.values()}
        observation_symbols = {}
        for row in executions.values():
            seen = observation_symbols.setdefault(row["_event_timestamp_ns"], set())
            if row["symbol"] in seen:
                raise ValueError("duplicate instrument valuation observation")
            seen.add(row["symbol"])
        if (
            not instruments
            or len(observation_symbols) != int(valuation["observed_mark_count"])
            or any(seen != instruments for seen in observation_symbols.values())
        ):
            raise ValueError("candidate valuation/source window differs")
        instruments = sorted(instruments)
        if symbol is not None and symbol not in instruments:
            raise ValueError("requested price instrument is not in the verified source")
        instrument = symbol or instruments[0]
        scales = set()
        if sorted(native["config"]["universe"]["symbols"]) != instruments:
            raise ValueError("candidate instrument differs from sealed source")
        restored_source = None
        if not coinbase_raw:
            child_entry = service.registry.load_registry_entry(run_id)
            collection_name = child_entry.get("replay_request_collection")
            if parent_manifest is not None:
                committed = package.load_committed(run_id)
                if committed.get("workflow") != "walk_forward_analysis":
                    raise ValueError("WFA request workflow differs")
                collections = [a for a in committed["artifacts"]
                               if a["artifact_type"] == "engine_request_collection.v2"]
                if len(collections) != 1:
                    raise ValueError("WFA request collection is not unique")
                collection_name = collections[0]["relative_path"]
            if collection_name:
                relative = Path(collection_name)
                if relative.is_absolute() or ".." in relative.parts:
                    raise ValueError("request collection escapes state root")
                collection = (service.registry.app_paths["root"] / relative).resolve()
                collection.relative_to(snapshot)
                if (
                    collection.is_symlink()
                    or Path(io_path(collection)).stat().st_size > 32 * 1024 * 1024
                ):
                    raise ValueError("request collection path or size invalid")
                artifact(collection)
                requests = json.loads(read_text(collection, encoding="utf-8"))
                selected = [
                    request
                    for request in requests
                    if request.get("strategy", {}).get("strategy_id") == candidate_id
                    and (parent_manifest is None or request.get("request_hash") == identity["request_hash"])
                ]
                if len(selected) != 1:
                    raise ValueError("candidate request identity differs")
                bound = selected[0]
                if parent_manifest is not None:
                    from backtester.EngineRequest_backtester import validate_engine_request
                    validate_engine_request(bound)
                    if bound.get("workflow", {}).get("workflow_id") != "walk_forward_analysis":
                        raise ValueError("WFA request workflow differs")
                    bundle.validate_against_engine_request(bound)
            else:
                # Existing single runs bind their saved request to the authenticated
                # native request hash below; a Matrix run-level ID cannot match.
                bound_path = snapshot / "bound_engine_request.json"
                bound_path.resolve().relative_to(snapshot)
                if (
                    bound_path.is_symlink()
                    or Path(io_path(bound_path)).stat().st_size > 32 * 1024 * 1024
                ):
                    raise ValueError("bound request path or size invalid")
                bound = json.loads(read_text(bound_path, encoding="utf-8"))
            if bound.get("strategy", {}).get("strategy_id") != candidate_id:
                raise ValueError("candidate request identity differs")
            if bound.get("request_hash") != identity["request_hash"]:
                from backtester.EvaluationInterval_backtester import (
                    resolve_evaluation_interval,
                    apply_evaluation_interval,
                )

                interval = resolve_evaluation_interval(
                    engine_request=bound,
                    manifest=manifest,
                    execution_session_labels=source_session_labels,
                )
                bound = apply_evaluation_interval(bound, interval)
            if (
                bound.get("request_hash") != identity["request_hash"]
                or bound.get("strategy", {}).get("strategy_id") != candidate_id
            ):
                raise ValueError("price source bound request differs")
            capability = bound["simulation"]["cash_quantity_capability"]
            effective = dict(
                capability,
                **capability.get("instrument_policies", {}).get(instrument, {}),
            )
            policy = effective.get("stock_price_basis_policy", {})
            if (
                not coinbase_raw
                and policy.get("execution_transform")
                == "restore_historical_share_units"
            ):
                if (
                    policy
                    != manifest["tables"]["stock_basis_action_evidence"].get(
                        "stock_price_basis_policy"
                    )
                    or policy
                    != manifest["tables"]["cash_execution_evidence"].get(
                        "stock_price_basis_policy"
                    )
                    or {
                        r["price_scale"]
                        for r in evidence.values()
                        if r["instrument_id"] == instrument
                    }
                    != {int(effective["price_scale"])}
                    or {
                        r["price_increment"]
                        for r in evidence.values()
                        if r["instrument_id"] == instrument
                    }
                    != {int(effective["price_increment"])}
                ):
                    raise ValueError("price source native/sealed policy differs")
                restored_source = run_cash_price_source_via_cli(
                    dict(
                        manifest=manifest,
                        bundle_root=str(manifest_path.parent),
                        request=bound,
                        request_hash=identity["request_hash"],
                        source_content_hash=source_hash,
                        symbol=instrument,
                        window_start=first,
                        window_end=last,
                    ),
                    timeout=30,
                )
                expected = dict(
                    schema_version="cash_price_source.v1",
                    request_hash=identity["request_hash"],
                    source_bundle_id=bundle_id,
                    source_content_hash=source_hash,
                    symbol=instrument,
                    window_start=first,
                    window_end=last,
                    price_scale=int(effective["price_scale"]),
                    price_increment=int(effective["price_increment"]),
                    original_bar_count=sum(
                        row["symbol"] == instrument for row in executions.values()
                    ),
                )
                self._validate_restored_source(restored_source, expected)
                selected_basis_reason = None
        # Native restored-price projection already fully replays the sealed
        # bundle and binds its validated result to this request and source.
        if restored_source is None:
            verify_source_replay()
        bars, previous = [], None
        for key, row in executions.items():
            cash_row, quote = evidence[key], quotes[key]
            if (
                not self._same_row(row, cash_row)
                or quote["symbol"] != row["symbol"]
                or quote["session_label"] != row["session_label"]
                or cash_row["instrument_id"] != row["symbol"]
                or row["execution_stream_id"] != stream["stream_id"]
                or row["symbol"] not in stream["symbols"]
                or cash_row["settlement_currency"] != identity["currency"]
            ):
                raise ValueError("cash/quote/execution row identity differs")
            if cash_row["price_basis"] != "raw_tradable":
                return dict(available=False, reason="unsupported_price_basis")
            # Replay already validates the formal atom/tick normalization. Match
            # the exact pre-normalization float bits; do not invent a tolerance.
            if (
                not coinbase_raw
                and restored_source is None
                and row["symbol"] == instrument
                and selected_basis_reason is None
            ):
                for field in ("open", "close"):
                    bits = struct.pack(">d", quote["quote_" + field]).hex()
                    if bits != cash_row[field + "_source_f64_bits"]:
                        raise ValueError("stock quote is not the cash raw price source")
            prices = [
                quote["quote_" + field] for field in ("open", "high", "low", "close")
            ]
            if (
                any(
                    not isinstance(p, (float, int)) or not math.isfinite(p) or p <= 0
                    for p in prices
                )
                or prices[1] < max(prices)
                or prices[2] > min(prices)
            ):
                raise ValueError("invalid raw quote OHLC")
            if row["symbol"] != instrument:
                continue
            ns = row["_event_timestamp_ns"]
            opened, closed = sessions[row["session_label"]]
            if not opened < ns <= row["_available_timestamp_ns"] <= closed:
                raise ValueError("source bar is outside its sealed session")
            if previous is not None and ns <= previous:
                raise ValueError("source bars not strictly ordered")
            previous = ns
            scales.add(cash_row["price_scale"])
            if restored_source is None:
                bars.append(
                    dict(
                        start_time_ns=str(ns),
                        end_time_ns=str(ns),
                        open=prices[0],
                        high=prices[1],
                        low=prices[2],
                        close=prices[3],
                        source_row_count=1,
                    )
                )
        if restored_source is not None:
            bars = restored_source["bars"]
            if scales != {restored_source["price_scale"]}:
                raise ValueError("restored price scale differs from verified source")
        if len(scales) != 1:
            raise ValueError("price scales differ")
        _, financial_path = package.require_candidate_artifact(
            run_id, candidate_id, ("cash_financial_events.v1",)
        )
        financial_record = artifact(financial_path)
        declared = {
            a["artifact_type"]: a["sha256"] for a in cash["validation"]["artifacts"]
        }
        if (
            financial_record["content_hash"].removeprefix("sha256:")
            != declared["cash_financial_events.v1"]
        ):
            raise ValueError("financial artifact differs from ledger validation")
        for name in (
            "cash_fill_lineage.v1.parquet",
            "cash_fill_lineage.v1.manifest.json",
        ):
            record = artifact(financial_path.parent / name)
            kind = (
                "cash_fill_lineage_manifest.v1"
                if name.endswith(".json")
                else "cash_fill_lineage.v1"
            )
            if record["content_hash"].removeprefix("sha256:") != declared[kind]:
                raise ValueError("lineage artifact differs from ledger validation")
        fills, fill_ids = [], set()
        financial = service.cash_financial_detail_contract
        parquet = pq.ParquetFile(io_path(financial_path))
        if parquet.metadata.num_rows > self.MAX_SOURCE_ROWS:
            raise ValueError("financial row budget exceeded")
        for batch in parquet.iter_batches(
            batch_size=200, columns=list(financial.REQUIRED_COLUMNS)
        ):
            for row in batch.to_pylist():
                base, payload = financial._validated_row(row)
                if financial._family_for_row(base, payload) == "fills":
                    if (
                        payload.get("instrument") not in instruments
                        or payload.get("currency", identity["currency"])
                        != identity["currency"]
                    ):
                        raise ValueError("native fill instrument/currency differs")
                    fill_id = str(payload.get("fill_id") or base.get("fill_id") or "")
                    if not fill_id or fill_id in fill_ids:
                        raise ValueError("fill IDs not unique")
                    fill_ids.add(fill_id)
                    fills.append(
                        dict(
                            base,
                            instrument=payload["instrument"],
                            **financial._exact_payload_fields(payload),
                        )
                    )
        financial._load_lineage(
            financial_path=financial_path,
            run_id=run_id,
            candidate_id=candidate_id,
            financial_hash=financial_record["content_hash"],
            expected_fill_ids=fill_ids,
            page_rows={"fills": fills},
        )
        if report["table_row_counts"]["fill_lineage"] != len(fills):
            raise ValueError("native validated fill count differs")
        markers = []
        for fill in fills:
            key = fill.get("execution_source_row_id")
            if key not in evidence:
                raise ValueError("fill lineage is not in sealed execution rows")
            raw = evidence[key]
            if fill.get("instrument") != raw["instrument_id"]:
                raise ValueError("native fill instrument differs from lineage source")
            if raw["instrument_id"] != instrument:
                continue
            ns = int(fill["effective_time_decimal"])
            if (
                not sessions[raw["session_label"]][0]
                <= ns
                <= raw["_available_timestamp_ns"]
            ):
                raise ValueError("fill time differs from lineage source")
            # cash_financial_event.v1 names its exact integer atom string
            # price_decimal. This is a field mapping, not price conversion.
            price = fill["price_decimal"]
            if not isinstance(price, str) or not price.isdigit() or int(price) <= 0:
                raise ValueError("fill price must be a positive exact atom string")
            markers.append(
                dict(
                    fill_id=fill["fill_id"],
                    event_time_ns=str(ns),
                    price_atoms=price,
                    side=fill["side"],
                    **({"order_id": fill["order_id"]} if fill.get("order_id") else {}),
                )
            )
        if selected_basis_reason:
            return dict(
                available=False,
                reason=selected_basis_reason,
                instruments=instruments,
                selected_instrument=instrument,
            )
        count = restored_source["original_bar_count"] if restored_source else len(bars)
        display = bars if restored_source else []
        if restored_source is None:
            size = (count + 1999) // 2000
            for offset in range(0, count, size):
                group = bars[offset : offset + size]
                display.append(
                    dict(
                        group[0],
                        end_time_ns=group[-1]["end_time_ns"],
                        high=max(b["high"] for b in group),
                        low=min(b["low"] for b in group),
                        close=group[-1]["close"],
                        source_row_count=len(group),
                    )
                )
        kept = (
            markers
            if len(markers) <= 6000
            else [markers[i * (len(markers) - 1) // 5999] for i in range(6000)]
        )
        chart = dict(
            candidate_id=candidate_id,
            instrument=instrument,
            price_scale=next(iter(scales)),
            source=dict(bundle_id=bundle_id, content_hash=source_hash),
            original_bar_count=count,
            displayed_bar_count=len(display),
            original_fill_count=len(markers),
            displayed_fill_count=len(kept),
            display_mode="aggregated_bars_native_fills",
            bars=display,
            markers=kept,
        )
        payload = dict(
            run_id=run_id,
            chart_type="cash_spot_price",
            title=instrument,
            x_axis="UTC",
            y_axis="Raw tradable price (" + identity["currency"] + ")",
            generated_at=datetime.now(timezone.utc).isoformat(),
            source_hashes=sources,
            artifact_source_refs=refs,
            price_chart=chart,
            series=[
                dict(
                    series_id=candidate_id,
                    label=instrument,
                    x=[b["end_time_ns"] for b in display],
                    y=[b["close"] for b in display],
                )
            ],
        )
        if len(json.dumps(payload, allow_nan=False).encode()) > self.MAX_BYTES:
            raise ValueError("cash price display budget exceeded")
        response = run_plot_bundle_via_cli(payload, timeout=30)
        if (
            response.get("chart_type") != "cash_spot_price"
            or response.get("run_id") != run_id
            or response.get("price_chart") != chart
            or response.get("source_hashes") != sources
            or response.get("artifact_source_refs") != refs
            or response.get("schema_version") != "plot_bundle.v1"
            or len(json.dumps(response, allow_nan=False).encode()) > self.MAX_BYTES
        ):
            raise ValueError("Rust cash price projection differs")
        response["instruments"] = instruments
        return response
