"""
Alias and convenience facade for the local persistent moving-window backend.

The canonical implementation lives in :mod:`limits.storage.file`
(:class:`~limits.storage.file.FileStorage`). This module exposes the names a
caller might naturally use for a *persistent* / *local* / *directory* backend
and a small rule-bound facade for the common collection-station usage::

    from limits.storage.persistent import PersistentMovingWindow

    quota = PersistentMovingWindow("/var/lib/collector/quota", limit=100, window_seconds=1)
    if quota.allow("station-7"):
        ...
    print(quota.remaining("station-7"))

    snap = quota.snapshot()          # pinned state + pinned time
    print(snap.remaining("station-7"))
    snap.close()

    quota.compact()                  # reclaim expired bytes
"""

from __future__ import annotations

from typing import Any

from ..strategies import MovingWindowRateLimiter
from ..util import WindowStats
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
from .reservation import QuotaRule, ReservationQuota  # noqa: F401

__all__ = [
    "CompactionResult",
    "FileStorage",
    "PersistentMovingWindow",
    "PersistentMovingWindowStorage",
    "PersistentStorage",
    "DirectoryStorage",
    "LocalStorage",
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

# Descriptive aliases for the same canonical backend.
PersistentStorage = FileStorage
PersistentMovingWindowStorage = FileStorage
DirectoryStorage = FileStorage
LocalStorage = FileStorage
FileMovingWindowStorage = FileStorage


class _FloatWindowRule:
    """Duck-typed rate-limit item for arbitrary (including fractional) windows.

    Integer-second windows use the real
    :class:`limits.RateLimitItemPerSecond` so keys and behaviour match the
    upstream library exactly; this fallback only exists for fractional windows.
    """

    def __init__(self, namespace: str, amount: int, window_seconds: float) -> None:
        self.namespace = namespace
        self.amount = int(amount)
        self._expiry = float(window_seconds)

    def get_expiry(self) -> float:
        return self._expiry

    def key_for(self, *identifiers: Any) -> str:
        window_part = str(int(self._expiry)) if self._expiry.is_integer() else repr(self._expiry)
        remainder = "/".join(
            [str(identifier) for identifier in identifiers]
            + [str(self.amount), window_part, "second"]
        )
        return f"{self.namespace}/{remainder}"

    def __repr__(self) -> str:
        return f"_FloatWindowRule({self.amount} per {self._expiry}s)"


class RuleSnapshot:
    """A :class:`~limits.storage.file.WindowSnapshot` bound to one rule.

    Every query is evaluated at the snapshot's fixed opening time, so querying
    different accounts at different wall-clock moments still answers for the
    single instant the snapshot was opened.
    """

    def __init__(self, snapshot: WindowSnapshot, item: RateLimitItemPerSecond) -> None:
        self._snapshot = snapshot
        self._item = item

    @property
    def now(self) -> float:
        return self._snapshot.now

    @property
    def closed(self) -> bool:
        return self._snapshot.closed

    def remaining(self, account: str) -> int:
        stats = self._snapshot.get_window_stats(self._item, account)
        return max(0, stats.remaining)

    def used(self, account: str) -> int:
        return self._snapshot.used(self._item.key_for(account), self._item.amount,
                                    self._item.get_expiry())

    def stats(self, account: str) -> WindowStats:
        return self._snapshot.get_window_stats(self._item, account)

    def keys(self) -> list[str]:
        return self._snapshot.keys()

    def close(self) -> None:
        self._snapshot.close()

    def __enter__(self) -> "RuleSnapshot":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def __repr__(self) -> str:
        return f"RuleSnapshot(rule={self._item!r}, at={self.now:.6f}, closed={self.closed})"


class PersistentMovingWindow:
    """Rule-bound, caller-friendly persistent moving-window quota.

    :param directory: local directory holding the durable log (created if absent).
    :param limit: maximum accepted units per window (e.g. 100).
    :param window_seconds: moving-window length in seconds (e.g. 1).
    :param namespace: limits key namespace (e.g. ``"COLLECT"``).
    :param storage: optional existing :class:`FileStorage` to bind to instead
        of constructing one from ``directory``.
    :param storage_options: forwarded to :class:`FileStorage`.
    """

    def __init__(
        self,
        directory: str | None = None,
        limit: int = 100,
        window_seconds: int | float = 1,
        namespace: str = "LIMITER",
        *,
        storage: FileStorage | None = None,
        **storage_options: Any,
    ) -> None:
        if storage is not None:
            self._storage = storage
        else:
            if directory is None:
                raise TypeError("directory is required unless storage= is provided")
            self._storage = FileStorage(directory, **storage_options)
        self.limit = int(limit)
        self.window_seconds = float(window_seconds)
        self.namespace = namespace
        # Whole-second windows use the real limits item (identical keys to the
        # rest of the limits ecosystem); fractional windows use the duck rule.
        if self.window_seconds.is_integer() and self.window_seconds >= 1:
            from ..limits import RateLimitItemPerSecond

            self._item = RateLimitItemPerSecond(
                amount=self.limit,
                multiples=int(self.window_seconds),
                namespace=namespace,
            )
        else:
            self._item = _FloatWindowRule(namespace, self.limit, self.window_seconds)
        self._window_float = float(self._item.get_expiry())
        self._limiter = MovingWindowRateLimiter(self._storage)

    @property
    def storage(self) -> FileStorage:
        return self._storage

    @property
    def item(self) -> RateLimitItemPerSecond:
        return self._item

    def key_for(self, account: str) -> str:
        return self._item.key_for(account)

    def allow(self, account: str, cost: int = 1) -> bool:
        """Deduct ``cost`` units for ``account``; True iff accepted."""
        return self._limiter.hit(self._item, account, cost=cost)

    #: Domain alias matching the problem wording ("扣款").
    deduct = allow
    hit = allow

    def remaining(self, account: str) -> int:
        """Current remaining quota using the live clock."""
        return max(0, self._limiter.get_window_stats(self._item, account).remaining)

    def stats(self, account: str) -> WindowStats:
        return self._limiter.get_window_stats(self._item, account)

    def test(self, account: str, cost: int = 1) -> bool:
        return self._limiter.test(self._item, account, cost=cost)

    def snapshot(self, *, now: float | None = None) -> RuleSnapshot:
        """Open a pinned read-only snapshot bound to this rule."""
        return RuleSnapshot(self._storage.snapshot(now=now), self._item)

    def raw_snapshot(self, *, now: float | None = None) -> WindowSnapshot:
        """Open the generic multi-rule :class:`WindowSnapshot`."""
        return self._storage.snapshot(now=now)

    def compact(self, *, now: float | None = None, retention_seconds: float | None = None):
        return self._storage.compact(now=now, retention_seconds=retention_seconds)

    def reclaim(self):
        return self._storage.reclaim()

    def backup(self, media_directory: str, point_name: str, **backup_options: Any):
        """Write a recovery point of this quota directory to a separate medium."""
        return self._storage.backup(media_directory, point_name, **backup_options)

    @classmethod
    def restore(
        cls,
        media_directory: str,
        point_name: str,
        target_directory: str,
        limit: int = 100,
        window_seconds: int | float = 1,
        namespace: str = "LIMITER",
        *,
        storage_options: dict[str, Any] | None = None,
    ) -> PersistentMovingWindow:
        """Restore a recovery point into an empty directory and bind a quota."""
        result = FileStorage.restore(
            media_directory,
            point_name,
            target_directory,
            storage_options=storage_options,
        )
        return cls(
            limit=limit,
            window_seconds=window_seconds,
            namespace=namespace,
            storage=result.storage,
        )

    def clear(self, account: str) -> None:
        self._limiter.clear(self._item, account)

    def reset(self) -> int | None:
        return self._storage.reset()

    def close(self) -> None:
        self._storage.close()

    def __enter__(self) -> "PersistentMovingWindow":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def __repr__(self) -> str:
        return (
            f"PersistentMovingWindow(directory={self._storage.directory!r}, "
            f"limit={self.limit}, window={self._window_float}s)"
        )


# Additional domain-vocabulary aliases for the rule-bound facade.
PersistentWindow = PersistentMovingWindow
LocalMovingWindow = PersistentMovingWindow
LocalQuota = PersistentMovingWindow
