"""
Implementations of storage backends to be used with
:class:`limits.strategies.RateLimiter` strategies
"""

from __future__ import annotations

import urllib

import limits

from .._storage_scheme import SCHEMES
from ..errors import ConfigurationError
from ..typing import Any, TypeAlias, cast
from .backup import (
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
from .base import MovingWindowSupport, SlidingWindowCounterSupport, Storage
from .file import (
    CompactionResult,
    FileStorage,
    ReservationConflict,
    ReservationError,
    ReserveOutcome,
    SettleOutcome,
    WindowSnapshot,
    open_snapshot,
)
from .memcached import MemcachedStorage
from .memory import MemoryStorage
from .mongodb import MongoDBStorage, MongoDBStorageBase
from .redis import RedisStorage
from .redis_cluster import RedisClusterStorage
from .redis_sentinel import RedisSentinelStorage
from .reservation import QuotaRule, ReservationQuota

StorageTypes: TypeAlias = "Storage | limits.aio.storage.Storage"

#: Names provided by the optional :mod:`limits.storage.persistent` facade.
_LAZY_PERSISTENT_EXPORTS = {
    "PersistentStorage": ("limits.storage.persistent", "PersistentStorage"),
    "PersistentMovingWindowStorage": (
        "limits.storage.persistent",
        "PersistentMovingWindowStorage",
    ),
    "PersistentMovingWindow": ("limits.storage.persistent", "PersistentMovingWindow"),
    "PersistentWindow": ("limits.storage.persistent", "PersistentWindow"),
    "LocalMovingWindow": ("limits.storage.persistent", "LocalMovingWindow"),
    "LocalQuota": ("limits.storage.persistent", "LocalQuota"),
    "DirectoryStorage": ("limits.storage.persistent", "DirectoryStorage"),
    "LocalStorage": ("limits.storage.persistent", "LocalStorage"),
    "RuleSnapshot": ("limits.storage.persistent", "RuleSnapshot"),
}


def __getattr__(name: str) -> Any:
    if name in _LAZY_PERSISTENT_EXPORTS:
        import importlib

        module_name, attr = _LAZY_PERSISTENT_EXPORTS[name]
        value = getattr(importlib.import_module(module_name), attr)
        globals()[name] = value
        return value
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def storage_from_string(
    storage_string: str, **options: float | str | bool
) -> StorageTypes:
    """
    Factory function to get an instance of the storage class based
    on the uri of the storage. In most cases using it should be sufficient
    instead of directly instantiating the storage classes. for example::

        from limits.storage import storage_from_string

        memory = storage_from_string("memory://")
        memcached = storage_from_string("memcached://localhost:11211")
        redis = storage_from_string("redis://localhost:6379")

    The same function can be used to construct the :ref:`storage:async storage`
    variants, for example::

        from limits.storage import storage_from_string

        memory = storage_from_string("async+memory://")
        memcached = storage_from_string("async+memcached://localhost:11211")
        redis = storage_from_string("async+redis://localhost:6379")

    :param storage_string: a string of the form ``scheme://host:port``.
     More details about supported storage schemes can be found at
     :ref:`storage:storage scheme`
    :param options: all remaining keyword arguments are passed to the
     constructor matched by :paramref:`storage_string`.
    :raises ConfigurationError: when the :attr:`storage_string` cannot be
     mapped to a registered :class:`limits.storage.Storage`
     or :class:`limits.aio.storage.Storage` instance.


    """
    scheme = urllib.parse.urlparse(storage_string).scheme

    if scheme not in SCHEMES:
        raise ConfigurationError(f"unknown storage scheme : {storage_string}")

    return cast(StorageTypes, SCHEMES[scheme](storage_string, **options))


__all__ = [
    "BackupError",
    "BackupInProgressError",
    "BackupResult",
    "CompactionResult",
    "DirectoryStorage",
    "FileStorage",
    "IncompleteRecoveryPointError",
    "LocalMovingWindow",
    "LocalQuota",
    "LocalStorage",
    "MemcachedStorage",
    "MemoryStorage",
    "MongoDBStorage",
    "MongoDBStorageBase",
    "MovingWindowSupport",
    "PersistentMovingWindow",
    "PersistentMovingWindowStorage",
    "PersistentStorage",
    "PersistentWindow",
    "QuotaRule",
    "RecoveryPointInfo",
    "RecoveryPointNotFoundError",
    "RedisClusterStorage",
    "RedisSentinelStorage",
    "RedisStorage",
    "ReservationConflict",
    "ReservationError",
    "ReservationQuota",
    "ReserveOutcome",
    "RestoreResult",
    "RestoreTargetError",
    "RuleSnapshot",
    "SettleOutcome",
    "SlidingWindowCounterSupport",
    "Storage",
    "UnknownBackupFormatError",
    "WindowSnapshot",
    "backup_storage",
    "cleanup_incomplete_points",
    "delete_recovery_point",
    "inspect_recovery_point",
    "list_recovery_points",
    "open_snapshot",
    "restore_backup",
    "storage_from_string",
]
