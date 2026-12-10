"""
Local directory-backed moving-window storage.

This module is a thin alias for :mod:`limits.storage.file` so that callers can
use the scheme-neutral ``limits.storage.local`` import path.
"""

from __future__ import annotations

from .backup import (  # noqa: F401
    BackupError,
    BackupInProgressError,
    BackupResult,
    IncompleteRecoveryPointError,
    RecoveryPointInfo,
    RecoveryPointNotFoundError,
    RestoreResult,
    RestoreTargetError,
    UnknownBackupFormatError,
    backup_storage,
    cleanup_incomplete_points,
    delete_recovery_point,
    inspect_recovery_point,
    list_recovery_points,
    restore_backup,
)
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
    "BackupError",
    "BackupInProgressError",
    "BackupResult",
    "CompactionResult",
    "DirectoryStorage",
    "FileStorage",
    "IncompleteRecoveryPointError",
    "LocalStorage",
    "PersistentMovingWindow",
    "PersistentMovingWindowStorage",
    "PersistentStorage",
    "QuotaRule",
    "RecoveryPointInfo",
    "RecoveryPointNotFoundError",
    "ReservationConflict",
    "ReservationError",
    "ReservationQuota",
    "ReserveOutcome",
    "RestoreResult",
    "RestoreTargetError",
    "RuleSnapshot",
    "SettleOutcome",
    "UnknownBackupFormatError",
    "WindowSnapshot",
    "backup_storage",
    "cleanup_incomplete_points",
    "delete_recovery_point",
    "inspect_recovery_point",
    "list_recovery_points",
    "open_snapshot",
    "restore_backup",
]
