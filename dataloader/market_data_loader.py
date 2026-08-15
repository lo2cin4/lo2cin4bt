"""Public facade for the one MarketDataBundle v3 loading route."""

from __future__ import annotations

from pathlib import Path
from typing import Optional


from .atomic_ingress_handoff import IngressHandoffMetadataBudget  # noqa: F401
from .bundle_loader import _BundleLoaderMixin
from .execution_ingress import _ExecutionIngressMixin
from .ingress_descriptors import _IngressDescriptorMixin
from .market_data_loader_support import *  # noqa: F403
from .market_data_loader_support import (
    MarketDataContractError,  # noqa: F401
    _FileIngressProjection,
    market_data_spec_from_requirements,  # noqa: F401
    provider_timeframe_capability,  # noqa: F401
)
from .provider_ingress import _ProviderIngressMixin
from .reference_ingress import _ReferenceIngressMixin

# ruff: noqa: F405


class MultiAssetMarketDataLoader(
    _BundleLoaderMixin,
    _IngressDescriptorMixin,
    _ProviderIngressMixin,
    _ExecutionIngressMixin,
    _ReferenceIngressMixin,
):
    def __init__(self, *, repo_root: Path):
        self.repo_root = Path(repo_root)
        self._ingress_projection: Optional[_FileIngressProjection] = None
