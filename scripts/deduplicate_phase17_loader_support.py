"""Replace copied loader preambles with the shared support namespace."""

from __future__ import annotations

from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
MODULES = {
    "bundle_loader.py": "_BundleLoaderMixin",
    "ingress_descriptors.py": "_IngressDescriptorMixin",
    "provider_ingress.py": "_ProviderIngressMixin",
    "execution_ingress.py": "_ExecutionIngressMixin",
    "reference_ingress.py": "_ReferenceIngressMixin",
}
HEADER = '''"""Cohesive internal component of the MarketDataBundle v3 loader."""

from __future__ import annotations

from .atomic_ingress_handoff import IngressHandoffMetadataBudget
from .market_data_loader_support import *  # noqa: F403

# ruff: noqa: F405
# Mixin attributes are supplied by MultiAssetMarketDataLoader.
# mypy: disable-error-code="attr-defined"

'''


for filename, class_name in MODULES.items():
    path = ROOT / "dataloader" / filename
    source = path.read_text(encoding="utf-8")
    marker = f"class {class_name}:"
    _, separator, body = source.partition(marker)
    if not separator:
        raise RuntimeError(f"missing {marker} in {path}")
    path.write_text(HEADER + marker + body, encoding="utf-8")
