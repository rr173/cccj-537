"""
Local directory-backed moving-window storage.

This module is a thin alias for :mod:`limits.storage.file` so that callers can
use the scheme-neutral ``limits.storage.local`` import path.
"""

from __future__ import annotations

from .file import (  # noqa: F401
    CompactionResult,
    FileStorage,
    ReservationConflict,
    ReservationError,
    ReserveOutcome,
    SettleOutcome,
    WindowSnapshot,
    open_snapshot,
)
from .persistent import (  # noqa: F401
    DirectoryStorage,
    LocalStorage,
    PersistentMovingWindow,
    PersistentMovingWindowStorage,
    PersistentStorage,
    RuleSnapshot,
)
from .reservation import QuotaRule, ReservationQuota  # noqa: F401

__all__ = [
    "CompactionResult",
    "DirectoryStorage",
    "FileStorage",
    "LocalStorage",
    "PersistentMovingWindow",
    "PersistentMovingWindowStorage",
    "PersistentStorage",
    "QuotaRule",
    "ReservationConflict",
    "ReservationError",
    "ReservationQuota",
    "ReserveOutcome",
    "RuleSnapshot",
    "SettleOutcome",
    "WindowSnapshot",
    "open_snapshot",
]
