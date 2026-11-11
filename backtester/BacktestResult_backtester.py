"""Canonical Python-side view of already-computed Rust backtest artifacts."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict

import pandas as pd


@dataclass(frozen=True)
class CashLedgerOnlyResult:
    """Rust-produced cash ledger result with no portfolio-performance claims."""

    schema_version: str
    result_type: str
    strategy_id: str
    request_id: str
    request_hash: str
    source_bundle_id: str
    source_content_hash: str
    status: str
    currency: str
    starting_cash_atoms: str
    cash_atoms: str
    position_quantity_atoms: str | None
    position_basis_atoms: str | None
    performance_claims: bool
    artifacts: Dict[str, Dict[str, Any]]
    execution_source_row_id: str = ""
    destination_row_id: str = ""
    prior_capacity_source_row_id: str = ""
    prior_capacity_source_identity: str = ""
    realized_pnl_atoms: str | None = None
    positions: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    nav_atoms: str | None = None
    receivable_atoms: str | None = None
    account_scope: str = "single_instrument"
    trade_summary: Dict[str, Any] | None = None

    @classmethod
    def from_rust_result(
        cls, payload: Dict[str, Any], *, expected_candidate_id: str
    ) -> "CashLedgerOnlyResult":
        if payload.get("schema_version") not in {"cash_ledger_result.v1", "cash_ledger_result.v2"}:
            raise ValueError("unsupported cash ledger result schema")
        if payload.get("result_type") != "cash_ledger_only":
            raise ValueError("cash result is not ledger-only")
        if payload.get("candidate_id") != expected_candidate_id:
            raise ValueError("cash ledger candidate identity mismatch")
        if payload.get("performance_claims") is not False:
            raise ValueError("cash ledger result must explicitly disable performance claims")
        if any(
            key in payload
            for key in (
                "final_equity",
                "total_return",
                "cagr",
                "sharpe",
                "max_drawdown",
                "equity_curve",
            )
        ):
            raise ValueError("cash ledger result contains portfolio performance fields")
        status = payload.get("status")
        if status not in {"filled", "no_trade"}:
            raise ValueError("cash ledger status is unsupported")
        artifacts = payload.get("artifacts")
        if not isinstance(artifacts, dict):
            raise ValueError("cash ledger artifact references are missing")
        if status == "filled" and not {
            "financial_events",
            "fill_lineage",
        }.issubset(artifacts):
            raise ValueError("filled cash ledger is missing financial or lineage artifacts")
        atom_fields = (
            "starting_cash_atoms",
            "cash_atoms",
            "position_quantity_atoms",
            "position_basis_atoms",
        )
        plural = payload["schema_version"] == "cash_ledger_result.v2"
        positions = payload.get("positions") if plural else {}
        if plural:
            from runtime_contracts.cash_portfolio_projection import validate_positions
            signed=payload.get("account_model")=="stock_margin_quantity"
            if payload.get("account_model") not in {None,"stock_margin_quantity"} or (signed and (not isinstance(payload.get("stock_margin_policy"),dict) or payload["stock_margin_policy"].get("schema_version")!="stock_margin_policy.v1" or not isinstance(payload.get("stock_margin"),dict) or payload["stock_margin"].get("schema_version")!="stock_margin_snapshot.v1")):
                raise ValueError("stock margin result requires explicit native policy/snapshot")
            validate_positions(positions,signed=signed)
            if status == "no_trade":
                if not {"financial_events", "fill_lineage", "execution_projection"}.issubset(artifacts):
                    raise ValueError("no-trade portfolio requires native artifacts")
                if any(int(position["quantity_atoms"]) != 0 for position in positions.values()):
                    raise ValueError("no-trade portfolio has an open position")
                if payload.get("cash_atoms") != payload.get("starting_cash_atoms") or payload.get("nav_atoms") != payload.get("starting_cash_atoms") or payload.get("receivable_atoms") != "0":
                    raise ValueError("no-trade portfolio is not flat")
            if payload.get("account_scope") != "shared_candidate_wallet" or any(key in payload for key in ("position_quantity_atoms", "position_basis_atoms", "realized_pnl_atoms")):
                raise ValueError("cash portfolio terminal cannot contain single-instrument scalars")
            atom_fields = ("starting_cash_atoms", "cash_atoms", "nav_atoms", "receivable_atoms")
        normalized_atoms: Dict[str, str] = {}
        realized = payload.get("realized_pnl_atoms")
        if realized is not None and (
            not isinstance(realized, str)
            or not realized.removeprefix("-").isdigit()
            or str(int(realized)) != realized
        ):
            raise ValueError("cash ledger realized_pnl_atoms must be a canonical integer string")
        for name in atom_fields:
            value = payload.get(name)
            if not isinstance(value, str) or not (value.removeprefix("-").isdigit() if plural and signed and name in {"nav_atoms","receivable_atoms"} else value.isdigit()):
                raise ValueError(f"cash ledger {name} must be a nonnegative integer string")
            normalized_atoms[name] = value
        identity_fields = (
            "request_id",
            "request_hash",
            "source_bundle_id",
            "source_content_hash",
            "currency",
        )
        if any(not isinstance(payload.get(name), str) or not payload[name] for name in identity_fields):
            raise ValueError("cash ledger identity/provenance fields are incomplete")
        lineage_fields = (
            "execution_source_row_id",
            "destination_row_id",
            "prior_capacity_source_row_id",
            "prior_capacity_source_identity",
        )
        if status == "filled" and any(
            not isinstance(payload.get(name), str) or not payload[name]
            for name in lineage_fields
        ):
            raise ValueError("filled cash ledger is missing sealed execution lineage")
        summary = payload.get("trade_summary")
        if summary is not None:
            if not isinstance(summary, dict) or not isinstance(summary.get("available"), bool):
                raise ValueError("cash ledger trade summary invalid")
            if summary["available"]:
                counts = [summary.get(key) for key in ("completed_count", "winning_count", "open_count")]
                if any(type(value) is not int or value < 0 for value in counts) or counts[1] > counts[0]:
                    raise ValueError("cash ledger trade summary counts invalid")
            if "execution_projection" not in artifacts:
                summary = None  # Legacy responses without a bound projection cannot supply counts.
        return cls(
            schema_version=payload["schema_version"],
            result_type="cash_ledger_only",
            strategy_id=expected_candidate_id,
            request_id=payload["request_id"],
            request_hash=payload["request_hash"],
            source_bundle_id=payload["source_bundle_id"],
            source_content_hash=payload["source_content_hash"],
            status=status,
            currency=payload["currency"],
            starting_cash_atoms=normalized_atoms["starting_cash_atoms"],
            cash_atoms=normalized_atoms["cash_atoms"],
            position_quantity_atoms=normalized_atoms.get("position_quantity_atoms"),
            position_basis_atoms=normalized_atoms.get("position_basis_atoms"),
            realized_pnl_atoms=realized,
            positions=positions,
            nav_atoms=normalized_atoms.get("nav_atoms"),
            receivable_atoms=normalized_atoms.get("receivable_atoms"),
            account_scope=str(payload.get("account_scope") or "single_instrument"),
            trade_summary=dict(summary) if summary is not None else None,
            performance_claims=False,
            artifacts={key: dict(value) for key, value in artifacts.items()},
            execution_source_row_id=str(payload.get("execution_source_row_id") or ""),
            destination_row_id=str(payload.get("destination_row_id") or ""),
            prior_capacity_source_row_id=str(payload.get("prior_capacity_source_row_id") or ""),
            prior_capacity_source_identity=str(payload.get("prior_capacity_source_identity") or ""),
        )


@dataclass(frozen=True)
class CashValuationResult:
    """Exact cash NAV-series summary, separate from the ledger-only contract."""

    schema_version: str
    result_type: str
    strategy_id: str
    request_id: str
    request_hash: str
    source_bundle_id: str
    source_content_hash: str
    currency: str
    valuation_model_id: str
    nav_status: str
    series_complete: bool
    expected_mark_count: str
    observed_mark_count: str
    window_start: str
    window_end: str
    final_nav_atoms: str | None
    terminal_position_open: bool
    terminal_liquidation: bool
    performance_claims: bool
    total_return_status: str
    unavailable_reason: str | None
    artifacts: Dict[str, Dict[str, Any]]

    @classmethod
    def from_rust_result(
        cls,
        payload: Dict[str, Any],
        *,
        expected_candidate_id: str,
        expected_request_id: str,
        expected_request_hash: str,
        expected_source_bundle_id: str,
        expected_source_content_hash: str,
    ) -> "CashValuationResult":
        if payload.get("schema_version") != "cash_valuation_result.v1":
            raise ValueError("unsupported cash valuation result schema")
        if payload.get("result_type") != "cash_valuation":
            raise ValueError("cash valuation result type is unsupported")
        expected_identity = {
            "candidate_id": expected_candidate_id,
            "request_id": expected_request_id,
            "request_hash": expected_request_hash,
            "source_bundle_id": expected_source_bundle_id,
            "source_content_hash": expected_source_content_hash,
        }
        if any(payload.get(key) != value or not value for key, value in expected_identity.items()):
            raise ValueError("cash valuation candidate/request/source identity mismatch")
        currency = payload.get("currency")
        model = payload.get("valuation_model_id")
        window_start = payload.get("window_start")
        window_end = payload.get("window_end")
        if any(not isinstance(value, str) or not value for value in (currency, model, window_start, window_end)):
            raise ValueError("cash valuation currency, model, or window is incomplete")
        if model not in {"sealed_raw_bar_close_r1", "sealed_raw_common_close_shared_wallet_r1", "sealed_raw_common_close_shared_stock_margin_r2"}:
            raise ValueError("cash valuation model is unsupported")
        status = payload.get("nav_status")
        complete = payload.get("series_complete")
        if status not in {"available", "unavailable"} or not isinstance(complete, bool):
            raise ValueError("cash valuation availability is invalid")
        counts: Dict[str, str] = {}
        for key in ("expected_mark_count", "observed_mark_count"):
            value = payload.get(key)
            if not isinstance(value, str) or not value.isdigit():
                raise ValueError(f"cash valuation {key} must be a nonnegative integer string")
            counts[key] = value
        expected_count = int(counts["expected_mark_count"])
        observed_count = int(counts["observed_mark_count"])
        if observed_count > expected_count:
            raise ValueError("cash valuation observed marks exceed the expected count")
        final_nav = payload.get("final_nav_atoms")
        reason = payload.get("unavailable_reason")
        if status == "available":
            if not complete or expected_count == 0 or observed_count != expected_count:
                raise ValueError("available cash NAV requires a complete required mark series")
            if not isinstance(final_nav, str) or not final_nav.lstrip("-").isdigit():
                raise ValueError("available cash NAV requires exact final NAV atoms")
            if reason is not None:
                raise ValueError("available cash NAV cannot contain an unavailable reason")
        else:
            if complete or final_nav is not None or not isinstance(reason, str) or not reason:
                raise ValueError("unavailable cash NAV must fail closed without a final NAV")
        if (
            not isinstance(payload.get("terminal_position_open"), bool)
            or payload.get("terminal_liquidation") is not False
            or payload.get("performance_claims") is not False
            or payload.get("total_return_status") != "unavailable"
        ):
            raise ValueError("cash valuation must disable liquidation and performance claims")
        if any(
            key in payload
            for key in ("total_return", "cagr", "sharpe", "max_drawdown", "equity_curve")
        ):
            raise ValueError("cash valuation result contains unsupported performance fields")
        artifacts = payload.get("artifacts")
        series = artifacts.get("valuation_series") if isinstance(artifacts, dict) else None
        if not isinstance(series, dict) or series.get("schema_version") != "cash_valuation_series.v1":
            raise ValueError("cash valuation series artifact reference is missing")
        row_count = series.get("row_count")
        if not isinstance(row_count, str) or not row_count.isdigit() or row_count != counts["observed_mark_count"]:
            raise ValueError("cash valuation series row count differs from observed marks")
        for key in ("path", "manifest_path", "sha256", "manifest_sha256"):
            if not isinstance(series.get(key), str) or not series[key]:
                raise ValueError(f"cash valuation series {key} is missing")
        if complete != (observed_count == expected_count and expected_count > 0):
            raise ValueError("cash valuation completeness differs from the expected mark count")
        return cls(
            schema_version="cash_valuation_result.v1",
            result_type="cash_valuation",
            strategy_id=expected_candidate_id,
            request_id=expected_request_id,
            request_hash=expected_request_hash,
            source_bundle_id=expected_source_bundle_id,
            source_content_hash=expected_source_content_hash,
            currency=currency,
            valuation_model_id=model,
            nav_status=status,
            series_complete=complete,
            expected_mark_count=counts["expected_mark_count"],
            observed_mark_count=counts["observed_mark_count"],
            window_start=window_start,
            window_end=window_end,
            final_nav_atoms=final_nav,
            terminal_position_open=payload["terminal_position_open"],
            terminal_liquidation=False,
            performance_claims=False,
            total_return_status="unavailable",
            unavailable_reason=reason,
            artifacts={"valuation_series": dict(series)},
        )


@dataclass
class MultiAssetBacktestResult:
    strategy_id: str
    equity_curve: pd.DataFrame
    holdings: pd.DataFrame
    rebalance_audit: pd.DataFrame
    rebalance_trades: pd.DataFrame
    feature_cache: Dict[str, Any]
    config: Dict[str, Any]
    validation_report: Dict[str, Any]
    risk_gate_events: pd.DataFrame = field(default_factory=pd.DataFrame)
    execution_equity_curve: pd.DataFrame = field(default_factory=pd.DataFrame)
    # {} is unavailable, not a verified zero-trade ledger.
    asset_ledger: Dict[str, pd.DataFrame] = field(default_factory=dict)
