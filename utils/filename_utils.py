"""Filename helpers for Windows-safe generated artifacts."""

from __future__ import annotations

import hashlib
import re
from typing import Any, Iterable


ARTIFACT_RUN_ID_MAX_LENGTH = 96
ARTIFACT_RUN_ID_DIGEST_LENGTH = 16


def safe_filename_part(value: Any, *, fallback: str = "artifact") -> str:
    """Return a portable filename component without changing readable short names."""
    text = str(value or "").strip()
    text = text.replace("+", "-")
    part = re.sub(r"[^0-9A-Za-z._-]+", "_", text)
    part = re.sub(r"_+", "_", part).strip("_.-")
    return part or fallback


def bounded_filename_part(
    value: Any, *, max_length: int = 96, fallback: str = "artifact"
) -> str:
    """Bound one filename component and append a hash only when truncation is needed."""
    part = safe_filename_part(value, fallback=fallback)
    if max_length <= 0 or len(part) <= max_length:
        return part
    digest = hashlib.sha1(part.encode("utf-8", errors="ignore")).hexdigest()[:10]
    if max_length <= len(digest) + 1:
        return digest[:max_length]
    prefix = part[: max_length - len(digest) - 1].rstrip("_.-")
    return f"{prefix}_{digest}" if prefix else digest[:max_length]


def bounded_filename_stem(
    value: Any, *, max_length: int = 96, fallback: str = "artifact"
) -> str:
    """Alias for output stems; kept semantic at call sites."""
    return bounded_filename_part(value, max_length=max_length, fallback=fallback)


def artifact_run_id_from_canonical_id(
    value: Any, *, fallback: str = "artifact"
) -> str:
    """Return the one filesystem-safe identity shared with Rust artifact storage.

    Rust's artifact writer collapses every non-ASCII-alphanumeric run to one
    underscore. That transform is lossy (``a:b`` and ``a_b`` collide), so a
    changed identity receives a loss-preserving digest suffix. Already-safe
    short IDs stay unchanged and readable; the returned value itself contains
    only characters that Rust's slugifier preserves.
    """

    canonical = str(value or "").strip()
    if not canonical:
        canonical = str(fallback or "artifact").strip() or "artifact"
    safe = re.sub(r"[^0-9A-Za-z]+", "_", canonical)
    safe = re.sub(r"_+", "_", safe).strip("_") or "artifact"
    if canonical == safe and len(safe) <= ARTIFACT_RUN_ID_MAX_LENGTH:
        return safe
    digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:ARTIFACT_RUN_ID_DIGEST_LENGTH]
    # Rust collapses consecutive underscores, so use one delimiter to make
    # slugify(storage_id) equal storage_id byte-for-byte.
    suffix = f"_{digest}"
    prefix_length = ARTIFACT_RUN_ID_MAX_LENGTH - len(suffix)
    prefix = safe[:prefix_length].rstrip("_")
    return f"{prefix}{suffix}" if prefix else digest[:ARTIFACT_RUN_ID_MAX_LENGTH]


def validate_artifact_run_identity(
    canonical_run_id: Any,
    artifact_run_id: Any,
    *,
    expected_storage_run_id: Any = None,
    known_canonical_ids: Iterable[Any] = (),
) -> str:
    """Validate one artifact run ID and reject lossy identity collisions."""

    canonical = str(canonical_run_id or "").strip()
    actual = str(artifact_run_id or "").strip()
    if not canonical or not actual:
        raise ValueError("artifact run identity is missing")

    expected = artifact_run_id_from_canonical_id(canonical)
    if (
        expected_storage_run_id is not None
        and str(expected_storage_run_id).strip() != expected
    ):
        raise ValueError("artifact storage identity is inconsistent")
    if actual != expected:
        raise ValueError("artifact run identity does not match canonical run identity")

    identities = [canonical]
    identities.extend(
        str(value).strip()
        for value in known_canonical_ids
        if str(value or "").strip()
    )
    mapped: dict[str, str] = {}
    for identity in identities:
        safe_id = artifact_run_id_from_canonical_id(identity)
        previous = mapped.get(safe_id)
        if previous is not None and previous != identity:
            raise ValueError(
                "artifact run identity mapping is ambiguous: "
                f"{previous!r} and {identity!r} map to {safe_id!r}"
            )
        mapped[safe_id] = identity
    return expected
