"""OS-native local configuration and API key storage for BYOK AI Copilot.

Secrets are never written inside the Git repository. On Windows, API keys are
encrypted with user-scoped Windows DPAPI (`CryptProtectData`); on macOS they
use the Keychain CLI when available; on Linux/POSIX they are stored in a
`0o600` user-private directory under XDG config.
"""

from __future__ import annotations

import base64
from dataclasses import dataclass
import json
import os
from pathlib import Path
import subprocess
import sys
from typing import Any

SERVICE_NAME = "lo2cin4bt.copilot"
DEFAULT_PROVIDER_ID = "openai"
DEFAULT_BASE_URL = "https://api.openai.com/v1"
DEFAULT_MODEL = "gpt-4.1-mini"


@dataclass(frozen=True)
class CopilotConfig:
    provider_id: str = DEFAULT_PROVIDER_ID
    base_url: str = DEFAULT_BASE_URL
    model: str = DEFAULT_MODEL
    temperature: float = 0.2

    def to_dict(self) -> dict[str, Any]:
        return {
            "provider_id": self.provider_id,
            "base_url": self.base_url,
            "model": self.model,
            "temperature": self.temperature,
        }


def mask_api_key(secret: str | None) -> str | None:
    if not secret:
        return None
    trimmed = secret.strip()
    if not trimmed:
        return None
    if len(trimmed) <= 8:
        return "*" * len(trimmed)
    return f"{trimmed[:4]}…{trimmed[-4:]}"


def default_config_dir() -> Path:
    override = os.environ.get("LO2CIN4BT_COPILOT_CONFIG_DIR", "").strip()
    if override:
        return Path(override)
    if sys.platform == "win32":
        appdata = os.environ.get("APPDATA") or str(Path.home() / "AppData" / "Roaming")
        return Path(appdata) / "lo2cin4bt"
    if sys.platform == "darwin":
        return Path.home() / "Library" / "Application Support" / "lo2cin4bt"
    xdg = os.environ.get("XDG_CONFIG_HOME") or str(Path.home() / ".config")
    return Path(xdg) / "lo2cin4bt"


def _dpapi_protect(raw: bytes) -> bytes:
    import ctypes
    from ctypes import wintypes

    class DATA_BLOB(ctypes.Structure):
        _fields_ = [("cbData", wintypes.DWORD), ("pbData", ctypes.POINTER(ctypes.c_char))]

    crypt32 = ctypes.windll.crypt32  # type: ignore[attr-defined]
    kernel32 = ctypes.windll.kernel32  # type: ignore[attr-defined]

    buf = ctypes.create_string_buffer(raw, len(raw))
    in_blob = DATA_BLOB(len(raw), ctypes.cast(buf, ctypes.POINTER(ctypes.c_char)))
    out_blob = DATA_BLOB()
    # CRYPTPROTECT_UI_FORBIDDEN = 0x1
    if not crypt32.CryptProtectData(
        ctypes.byref(in_blob),
        "lo2cin4bt-copilot-key",
        None,
        None,
        None,
        0x1,
        ctypes.byref(out_blob),
    ):
        raise OSError("Windows DPAPI CryptProtectData failed")
    try:
        return ctypes.string_at(out_blob.pbData, out_blob.cbData)
    finally:
        kernel32.LocalFree(out_blob.pbData)


def _dpapi_unprotect(cipher: bytes) -> bytes:
    import ctypes
    from ctypes import wintypes

    class DATA_BLOB(ctypes.Structure):
        _fields_ = [("cbData", wintypes.DWORD), ("pbData", ctypes.POINTER(ctypes.c_char))]

    crypt32 = ctypes.windll.crypt32  # type: ignore[attr-defined]
    kernel32 = ctypes.windll.kernel32  # type: ignore[attr-defined]

    buf = ctypes.create_string_buffer(cipher, len(cipher))
    in_blob = DATA_BLOB(len(cipher), ctypes.cast(buf, ctypes.POINTER(ctypes.c_char)))
    out_blob = DATA_BLOB()
    if not crypt32.CryptUnprotectData(
        ctypes.byref(in_blob),
        None,
        None,
        None,
        None,
        0x1,
        ctypes.byref(out_blob),
    ):
        raise OSError("Windows DPAPI CryptUnprotectData failed")
    try:
        return ctypes.string_at(out_blob.pbData, out_blob.cbData)
    finally:
        kernel32.LocalFree(out_blob.pbData)


class CopilotSecretStore:
    """Stores non-secret Copilot settings and OS-protected API keys per provider."""

    def __init__(self, config_dir: Path | None = None) -> None:
        self._dir = config_dir or default_config_dir()
        self._config_path = self._dir / "copilot-config.json"
        self._secrets_path = self._dir / "copilot-secrets.json"

    @property
    def config_dir(self) -> Path:
        return self._dir

    def load_config(self) -> CopilotConfig:
        if not self._config_path.is_file():
            return CopilotConfig()
        try:
            raw = json.loads(self._config_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return CopilotConfig()
        if not isinstance(raw, dict):
            return CopilotConfig()
        provider_id = str(raw.get("provider_id") or DEFAULT_PROVIDER_ID).strip()
        base_url = str(raw.get("base_url") or DEFAULT_BASE_URL).strip()
        model = str(raw.get("model") or DEFAULT_MODEL).strip()
        try:
            temp = float(raw.get("temperature", 0.2))
        except (TypeError, ValueError):
            temp = 0.2
        temp = max(0.0, min(1.5, temp))
        return CopilotConfig(
            provider_id=provider_id,
            base_url=base_url,
            model=model,
            temperature=temp,
        )

    def save_config(self, config: CopilotConfig) -> CopilotConfig:
        self._dir.mkdir(parents=True, exist_ok=True)
        self._config_path.write_text(
            json.dumps(config.to_dict(), indent=2, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )
        return config

    def _read_secrets_map(self) -> dict[str, dict[str, str]]:
        if not self._secrets_path.is_file():
            return {}
        try:
            data = json.loads(self._secrets_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return {}
        return data if isinstance(data, dict) else {}

    def _write_secrets_map(self, data: dict[str, dict[str, str]]) -> None:
        self._dir.mkdir(parents=True, exist_ok=True)
        self._secrets_path.write_text(
            json.dumps(data, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        if sys.platform != "win32":
            try:
                os.chmod(self._secrets_path, 0o600)
            except OSError:
                pass

    def _macos_keychain_set(self, provider_id: str, api_key: str) -> bool:
        if sys.platform != "darwin":
            return False
        res = subprocess.run(
            [
                "security",
                "add-generic-password",
                "-U",
                "-s",
                SERVICE_NAME,
                "-a",
                provider_id,
                "-w",
                api_key,
            ],
            capture_output=True,
            check=False,
        )
        return res.returncode == 0

    def _macos_keychain_get(self, provider_id: str) -> str | None:
        if sys.platform != "darwin":
            return None
        res = subprocess.run(
            [
                "security",
                "find-generic-password",
                "-s",
                SERVICE_NAME,
                "-a",
                provider_id,
                "-w",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        if res.returncode == 0:
            val = res.stdout.strip()
            return val or None
        return None

    def _macos_keychain_delete(self, provider_id: str) -> None:
        if sys.platform != "darwin":
            return
        subprocess.run(
            [
                "security",
                "delete-generic-password",
                "-s",
                SERVICE_NAME,
                "-a",
                provider_id,
            ],
            capture_output=True,
            check=False,
        )

    def set_api_key(self, provider_id: str, api_key: str) -> None:
        cleaned = api_key.strip()
        if not cleaned:
            self.delete_api_key(provider_id)
            return
        if sys.platform == "darwin" and self._macos_keychain_set(provider_id, cleaned):
            return
        secrets_map = self._read_secrets_map()
        if sys.platform == "win32":
            protected = _dpapi_protect(cleaned.encode("utf-8"))
            secrets_map[provider_id] = {
                "scheme": "win32_dpapi_v1",
                "ciphertext": base64.b64encode(protected).decode("ascii"),
            }
        else:
            secrets_map[provider_id] = {
                "scheme": "file_0600_b64_v1",
                "ciphertext": base64.b64encode(cleaned.encode("utf-8")).decode("ascii"),
            }
        self._write_secrets_map(secrets_map)

    def get_api_key(self, provider_id: str) -> str | None:
        if sys.platform == "darwin":
            keychain_val = self._macos_keychain_get(provider_id)
            if keychain_val:
                return keychain_val
        secrets_map = self._read_secrets_map()
        entry = secrets_map.get(provider_id)
        if not isinstance(entry, dict):
            return None
        scheme = entry.get("scheme")
        ciphertext = entry.get("ciphertext")
        if not isinstance(ciphertext, str) or not ciphertext:
            return None
        try:
            raw_bytes = base64.b64decode(ciphertext.encode("ascii"))
            if scheme == "win32_dpapi_v1" and sys.platform == "win32":
                return _dpapi_unprotect(raw_bytes).decode("utf-8")
            if scheme == "file_0600_b64_v1":
                return raw_bytes.decode("utf-8")
        except (OSError, ValueError):
            return None
        return None

    def delete_api_key(self, provider_id: str) -> None:
        self._macos_keychain_delete(provider_id)
        secrets_map = self._read_secrets_map()
        if provider_id in secrets_map:
            del secrets_map[provider_id]
            self._write_secrets_map(secrets_map)

    def storage_backend_label(self) -> str:
        if sys.platform == "win32":
            return "Windows DPAPI (OS User Key)"
        if sys.platform == "darwin":
            return "macOS Keychain"
        return "Local Private File (0600)"
