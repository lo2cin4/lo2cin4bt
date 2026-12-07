"""BYOK Guided AI Copilot backend for lo2cin4bt v2.4.

Provides two universal LLM adapters (OpenAI-Compatible and Anthropic Messages),
OS-native local secret storage outside the repository, and a bounded tool-calling
bridge directly wired to lo2cin4bt's official research tools.
"""

from .providers import PROVIDER_PRESETS, CopilotProviderError, ProviderPreset
from .secret_store import CopilotConfig, CopilotSecretStore
from .service import CopilotService

__all__ = [
    "CopilotConfig",
    "CopilotProviderError",
    "CopilotSecretStore",
    "CopilotService",
    "PROVIDER_PRESETS",
    "ProviderPreset",
]
