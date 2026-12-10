"""
Two-level reservation / settlement API for the local persistent backend.

The collection-station problem deducts from *two* moving-window quota lines at
once (a station-wide line and a per-device line), where the actual usage is
only known once a sampling batch completes. Deducting the upper bound twice
cannot release just the unused part afterwards, and deducting the two lines
separately can leave the station quota consumed after the device quota
rejected the batch. This module adds an idempotent, crash-safe two-phase
protocol on top of :class:`~limits.storage.file.FileStorage`:

* :meth:`ReservationQuota.reserve` atomically checks both moving windows and,
  only when both have enough room, records one reservation that holds the
  requested amount on both lines until its deadline;
* :meth:`ReservationQuota.settle` reports the measured actual usage, releases
  the unused part of both lines immediately and keeps the actual usage
  occupying each window at the original reservation timestamp until that
  window's original expiry;
* an unsettled reservation reaching its deadline releases both lines
  automatically; a later settle reports ``"expired"`` without moving any
  quota;
* every verdict (acceptance, rejection, applied/expired settlement) is
  durably keyed by the caller supplied request id, so losing the response and
  retrying with the same id and parameters returns the original result even
  after a crash, reopen, expiration and space reclamation.

Example::

    from limits.storage.reservation import QuotaRule, ReservationQuota

    quota = ReservationQuota("/var/lib/collector/quota")
    station = QuotaRule(namespace="STATION", identifier="site-1",
                        limit=1000, window_seconds=60)
    device = QuotaRule(namespace="DEVICE", identifier="probe-7",
                       limit=100, window_seconds=10)

    result = quota.reserve("batch-2026-001", station, device,
                           amount=8, ttl_seconds=5)
    if not result.accepted:
        ...  # neither quota line changed
    else:
        outcome = quota.settle("batch-2026-001", actual=3)
        # 5 units released on both lines; 3 units remain until window expiry
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .file import (
    FileStorage,
    ReservationConflict,
    ReservationError,
    ReserveOutcome,
    SettleOutcome,
)

__all__ = [
    "QuotaRule",
    "ReservationConflict",
    "ReservationError",
    "ReservationQuota",
    "ReserveOutcome",
    "SettleOutcome",
]


@dataclass(frozen=True)
class QuotaRule:
    """One moving-window billing line (station-wide or per-device).

    The rule owns its :mod:`limits`-compatible billing key, upper bound and
    window length. Two rules used in one reservation may have different limits
    and different window lengths, and they always use different billing keys.

    :param namespace: key namespace (e.g. ``"STATION"`` / ``"DEVICE"``).
    :param identifier: station or device identifier embedded in the key.
    :param limit: maximum accepted units inside one moving window.
    :param window_seconds: moving-window length in seconds (positive; may be
        fractional).
    """

    namespace: str
    identifier: str
    limit: int
    window_seconds: float

    def __post_init__(self) -> None:
        if int(self.limit) <= 0:
            raise ValueError("QuotaRule.limit must be a positive integer")
        if float(self.window_seconds) <= 0:
            raise ValueError("QuotaRule.window_seconds must be positive")
        if not str(self.namespace) or not str(self.identifier):
            raise ValueError("QuotaRule namespace and identifier must be non-empty")

    @property
    def key(self) -> str:
        """The stable billing key used inside the persistent directory."""
        window = float(self.window_seconds)
        window_part = str(int(window)) if window.is_integer() else repr(window)
        return (
            f"{self.namespace}/{self.identifier}/{int(self.limit)}/{window_part}/second"
        )

    @classmethod
    def from_item(
        cls, item: Any, identifier: str, *, namespace: str | None = None
    ) -> QuotaRule:
        """Build a rule from a :class:`limits.RateLimitItem`."""
        return cls(
            namespace=namespace if namespace is not None else str(item.namespace),
            identifier=str(identifier),
            limit=int(item.amount),
            window_seconds=float(item.get_expiry()),
        )

    def __repr__(self) -> str:
        return (
            f"QuotaRule(namespace={self.namespace!r}, identifier={self.identifier!r}, "
            f"limit={int(self.limit)}, window_seconds={float(self.window_seconds)})"
        )


class ReservationQuota:
    """Caller-facing two-level reservation / settlement facade.

    :param directory: local business directory (created if absent); multiple
        processes may open the same directory concurrently.
    :param storage: an existing :class:`FileStorage` to reuse instead of
        opening ``directory``.
    :param storage_options: forwarded to :class:`FileStorage` when this facade
        opens the directory itself.
    """

    def __init__(
        self,
        directory: str | Path | None = None,
        *,
        storage: FileStorage | None = None,
        **storage_options: Any,
    ) -> None:
        if storage is not None:
            self._storage = storage
            self._owns_storage = False
        else:
            if directory is None:
                raise TypeError("directory is required unless storage= is provided")
            self._storage = FileStorage(directory, **storage_options)
            self._owns_storage = True

    @property
    def storage(self) -> FileStorage:
        return self._storage

    @property
    def directory(self) -> str:
        return self._storage.directory

    # -- reservation ---------------------------------------------------------

    def reserve(
        self,
        request_id: str,
        station: QuotaRule,
        device: QuotaRule,
        amount: int,
        ttl_seconds: float,
    ) -> ReserveOutcome:
        """Atomically reserve ``amount`` units on both quota lines.

        Accepted only when both moving windows have enough room; otherwise
        neither line changes and the rejection is durably recorded under
        ``request_id``. The reservation validity must be positive and must not
        exceed either window length.

        Retrying with the same ``request_id`` and identical parameters returns
        the original verdict (including an earlier rejection) without touching
        the quotas. Different parameters for a known id raise
        :class:`ReservationConflict` and leave every quota unchanged.
        """
        self._validate_pair(station, device)
        if int(amount) <= 0:
            raise ValueError("reservation amount must be a positive integer")
        ttl = float(ttl_seconds)
        if not (ttl > 0):
            raise ValueError("reservation ttl must be positive")
        if ttl > float(station.window_seconds) or ttl > float(device.window_seconds):
            raise ValueError(
                "reservation ttl must not exceed either moving-window length"
            )
        return self._storage.reserve(
            str(request_id),
            station.key,
            int(station.limit),
            float(station.window_seconds),
            device.key,
            int(device.limit),
            float(device.window_seconds),
            int(amount),
            ttl,
        )

    def settle(self, request_id: str, actual: int) -> SettleOutcome:
        """Settle an accepted reservation with the measured actual usage.

        ``actual`` may be zero and must not exceed the reserved amount. The
        unused part of both lines is released at once; the actual usage is
        charged at the reservation timestamp and leaves each window at its
        original expiry. Settling a never-accepted id raises
        :class:`ReservationError`; settling after the deadline returns an
        ``"expired"`` outcome (the whole hold had already been released);
        retrying a recorded settle with a different ``actual`` raises
        :class:`ReservationConflict`.
        """
        if int(actual) < 0:
            raise ValueError("actual usage must be a non-negative integer")
        return self._storage.settle(str(request_id), int(actual))

    @staticmethod
    def _validate_pair(station: QuotaRule, device: QuotaRule) -> None:
        if not isinstance(station, QuotaRule) or not isinstance(device, QuotaRule):
            raise TypeError("station and device must be QuotaRule instances")
        if station.key == device.key:
            raise ValueError("station and device must use different billing keys")

    # -- shared quota views --------------------------------------------------

    def remaining(self, rule: QuotaRule) -> int:
        """Live remaining units of one billing line (holds and usage counted)."""
        _start, used = self._storage.get_moving_window(
            rule.key, int(rule.limit), float(rule.window_seconds)
        )
        return max(0, int(rule.limit) - used)

    def used(self, rule: QuotaRule) -> int:
        """Units currently inside one line's moving window."""
        _start, used = self._storage.get_moving_window(
            rule.key, int(rule.limit), float(rule.window_seconds)
        )
        return used

    def deduct(self, rule: QuotaRule, cost: int = 1) -> bool:
        """Ordinary deduction on one line; shares the quota with reservations."""
        return self._storage.acquire_entry(
            rule.key, int(rule.limit), float(rule.window_seconds), int(cost)
        )

    hit = deduct

    def snapshot(self, *, now: float | None = None):
        """Open a time-pinned read-only snapshot covering both quota lines."""
        return self._storage.snapshot(now=now)

    def compact(self, **kwargs: Any):
        """Reclaim expired space; the reservation ledger is always retained."""
        return self._storage.compact(**kwargs)

    reclaim = compact

    def backup(self, media_directory: str, point_name: str, **backup_options: Any):
        """Write a recovery point of this business directory to a medium.

        The captured ledger keeps every reserve/settle verdict, so request-id
        retries on the restored standby replay the original decisions.
        """
        return self._storage.backup(media_directory, point_name, **backup_options)

    @classmethod
    def restore(
        cls,
        media_directory: str,
        point_name: str,
        target_directory: str,
        *,
        storage_options: dict[str, Any] | None = None,
    ) -> ReservationQuota:
        """Restore a recovery point into an empty directory and open the quota."""
        result = FileStorage.restore(
            media_directory,
            point_name,
            target_directory,
            storage_options=storage_options,
        )
        return cls(storage=result.storage)

    def close(self) -> None:
        if self._owns_storage:
            self._storage.close()

    def __enter__(self) -> ReservationQuota:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def __repr__(self) -> str:
        return f"ReservationQuota(directory={self.directory!r})"
