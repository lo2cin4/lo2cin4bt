from __future__ import annotations

# This module is the explicit dependency namespace for the extracted runtime
# responsibilities; imports are intentionally re-exported through ``__all__``.
# ruff: noqa: F401

import copy
import hashlib
import json
import math
import logging
import os
import re
import secrets
import shutil
import threading
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence

import numpy as np
import pandas as pd
from dataloader.market_data_bundle import MarketDataBundleV3
from backtester.EngineRequest_backtester import validate_canonical_candidate_id
from runtime_contracts.timeframe_contracts import validate_bar_time_contract

from backtester.StrategyRunConfig_backtester import (
    is_strategy_run_schema_version,
    is_wfa_run_schema_version,
    normalize_strategy_run_config,
    normalize_wfa_run_config,
    plan_strategy_execution,
    resolve_wfa_strategy_run_path,
    validate_repo_relative_json_path,
)
from utils.path_resolver import (
    ensure_workspace_structure,
    resolve_input_path,
)
from app.api.labels import (
    build_trading_identity,
    canonical_artifact_filename,
    canonical_config_filename,
    canonical_stem,
    decorate_config_item,
    display_identity_label,
)
from app.api.shared_chart_series import SharedChartSeriesStore

from .registry import AppRegistry
from .module_identity import VALIDATION_WORKFLOW_CANONICAL, module_matches

INCLUDED_STRATEGY_EXAMPLE_FILENAMES = frozenset(
    {
        "strategy-run-btcusdt-binance-1m-sma-wide-matrix-example.json",
        "strategy-run-btcusdt-binance-1m-drop-2-5pct-hold-1-20-matrix-example.json",
        "strategy-run-btcusdt-binance-1m-sma-10-20-example.json",
        "strategy-run-btcusdt-binance-monthly-nth-weekday-same-session-matrix-example.json",
        "strategy-run-kospi-sndk-yfinance-daily-same-session-example.json",
        "strategy-run-qqq-tlt-gld-yfinance-monthly-hedge-overlay-example.json",
        "strategy-run-qqq-yfinance-daily-sma-cross-matrix-example.json",
        "strategy-run-spy-qqq-yfinance-monthly-pair-spread-example.json",
        "strategy-run-us-etf-yfinance-daily-selection-timing-momentum-sma-example.json",
        "strategy-run-us-sector-etf-yfinance-monthly-12-1-long-short-rotation-example.json",
        "strategy-run-voo-gld-yfinance-daily-momentum90-sma250-rotation-example.json",
        "strategy-run-vti-avuv-vxus-sgol-dbmf-yfinance-yearly-rebalance-example.json",
    }
)

_STAGE_ORDER = [
    "config_validation",
    "dataloader",
    "backtester",
    "valid",
    "metricstracker",
    "statanalyser",
    VALIDATION_WORKFLOW_CANONICAL,
    "app_export",
]


def _autorunner_config_validator_cls():
    from autorunner.ConfigValidator_autorunner import (
        ConfigValidator as AutorunnerConfigValidator,
    )

    return AutorunnerConfigValidator


def _autorunner_config_loader_cls():
    from autorunner.ConfigLoader_autorunner import (
        ConfigLoader as AutorunnerConfigLoader,
    )

    return AutorunnerConfigLoader


def _autorunner_data_loader_cls():
    from autorunner.DataLoader_autorunner import DataLoaderAutorunner

    return DataLoaderAutorunner


def _autorunner_backtest_runner_cls():
    from autorunner.BacktestRunner_autorunner import BacktestRunnerAutorunner

    return BacktestRunnerAutorunner


def _autorunner_metrics_runner_cls():
    from autorunner.MetricsRunner_autorunner import MetricsRunnerAutorunner

    return MetricsRunnerAutorunner


def _autorunner_statanalyser_runner_cls():
    from autorunner.StatAnalyserRunner_autorunner import StatAnalyserRunnerAutorunner

    return StatAnalyserRunnerAutorunner


def _audit_reader_cls():
    from backtester.AuditReader_backtester import AuditReaderBacktester

    return AuditReaderBacktester


def _constituents_validator_api():
    from backtester.UniverseConstituentsValidator_backtester import (
        CONSTITUENTS_SOURCE_TYPES,
        constituents_path_declared,
        constituents_source_ref,
        declared_constituents_hash,
        validate_historical_universe_constituents,
    )

    return {
        "CONSTITUENTS_SOURCE_TYPES": CONSTITUENTS_SOURCE_TYPES,
        "constituents_path_declared": constituents_path_declared,
        "constituents_source_ref": constituents_source_ref,
        "declared_constituents_hash": declared_constituents_hash,
        "validate_historical_universe_constituents": validate_historical_universe_constituents,
    }


__all__ = [name for name in globals() if not name.startswith("__")]
