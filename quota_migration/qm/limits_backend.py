"""Quota backend built on the real ``limits`` Redis moving-window storage.

The decision path uses :class:`limits.storage.redis.RedisStorage` and the exact
Lua scripts shipped with the checked-out ``limits`` package
(``acquire_moving_window.lua`` / ``moving_window.lua``). We invoke the
registered scripts directly with an explicit timestamp so that every response
can echo the precise stamp that was appended -- this lets the end-to-end
verifier replay one continuous moving-window history from the client log.

Key layout (identical to what the existing tenants already use)::

    <key_prefix>:<RuleSpec.namespace>/<account>/<amount>/<multiples>/<granularity>

e.g. ``LIMITS:COLLECT/station-7/10/1/minute`` -> LIST of float timestamp
strings, newest entry at the head, batches of ``units`` equal timestamps.
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from typing import Any

from qm.config import RuleSpec


@dataclass
class DeductOutcome:
    allowed: bool
    reason: str
    limit: int
    window_seconds: int
    used: int
    remaining: int
    reset_at: float
    stamp_s: float
    stats_at_s: float
    entries: list[float] = field(default_factory=list)

    def to_response(self) -> dict[str, Any]:
        return {
            "allowed": self.allowed,
            "reason": self.reason,
            "limit": self.limit,
            "window_seconds": self.window_seconds,
            "used": self.used,
            "remaining": self.remaining,
            "reset_at": round(self.reset_at, 6),
            "stamp_s": round(self.stamp_s, 6),
            "stamp_ms": int(round(self.stamp_s * 1000)),
            "stats_at_s": round(self.stats_at_s, 6),
            "stats_at_ms": int(round(self.stats_at_s * 1000)),
            "entries": [round(e, 6) for e in self.entries],
        }


@dataclass
class QueryOutcome:
    limit: int
    window_seconds: int
    used: int
    remaining: int
    reset_at: float
    stats_at_s: float
    entries: list[float] = field(default_factory=list)

    def to_response(self) -> dict[str, Any]:
        return {
            "allowed": None,
            "reason": "query",
            "limit": self.limit,
            "window_seconds": self.window_seconds,
            "used": self.used,
            "remaining": self.remaining,
            "reset_at": round(self.reset_at, 6),
            "stamp_s": None,
            "stamp_ms": None,
            "stats_at_s": round(self.stats_at_s, 6),
            "stats_at_ms": int(round(self.stats_at_s * 1000)),
            "entries": [round(e, 6) for e in self.entries],
        }


class LimitsQuotaBackend:
    """One ``limits`` Redis moving-window backend bound to a URI + prefix."""

    def __init__(self, uri: str, key_prefix: str, rules: dict[str, RuleSpec]):
        self.uri = uri
        self.key_prefix = key_prefix
        self.rules = rules
        self._lock = threading.RLock()
        self._storage = None
        self._build()

    def _build(self) -> None:
        # Imported lazily so the package can be imported without the optional
        # redis dependency in tooling that only needs the migration model.
        from limits.storage import RedisStorage

        self._storage = RedisStorage(
            self.uri,
            key_prefix=self.key_prefix,
            socket_timeout=10,
            socket_connect_timeout=5,
            health_check_interval=30,
        )

    def rebind(self, uri: str | None = None, key_prefix: str | None = None) -> None:
        with self._lock:
            if uri is not None:
                self.uri = uri
            if key_prefix is not None:
                self.key_prefix = key_prefix
            self._build()

    @property
    def storage(self):
        return self._storage

    def _rule(self, rule_name: str) -> RuleSpec:
        try:
            return self.rules[rule_name]
        except KeyError as exc:
            raise UnknownRule(rule_name, sorted(self.rules)) from exc

    def data_key(self, rule_name: str, account: str) -> tuple[str, RuleSpec]:
        rule = self._rule(rule_name)
        item = rule.item(account)
        with self._lock:
            key = self._storage.prefixed_key(item.key_for(account))
        return key, rule

    def ping(self) -> bool:
        try:
            return bool(self._storage.check())
        except Exception:
            return False

    def _window_snapshot(self, key: str, rule: RuleSpec, now: float) -> tuple[int, float, list[float]]:
        """Run limits' query Lua and read the raw list for audit echoes."""
        expiry = rule.window_seconds
        window = self._storage.lua_moving_window(
            [key], [now - expiry, rule.amount]
        )
        if window:
            oldest = float(window[0])
            count = int(window[1])
            reset_at = oldest + expiry
        else:
            count = 0
            reset_at = now + expiry
        raw = self._storage.get_connection().lrange(key, 0, -1)
        entries: list[float] = []
        for member in raw:
            try:
                entries.append(float(member))
            except (TypeError, ValueError):
                continue
        return count, reset_at, entries

    def deduct(self, rule_name: str, account: str, units: int) -> DeductOutcome:
        if not isinstance(units, int) or isinstance(units, bool) or units <= 0:
            raise ValueError("units must be a positive integer")
        key, rule = self.data_key(rule_name, account)

        # Same call as MovingWindowRateLimiter.hit -> RedisStorage.acquire_entry,
        # but with an explicit timestamp so we can report the exact stamp.
        stamp = time.time()
        acquired = bool(
            self._storage.lua_acquire_moving_window(
                [key], [stamp, rule.amount, rule.window_seconds, units]
            )
        )

        stats_at = time.time()
        count, reset_at, entries = self._window_snapshot(key, rule, stats_at)
        remaining = max(0, rule.amount - count)

        if acquired:
            reason = "allowed"
        elif units > rule.amount:
            # The limits script rejects amount > limit before any write.
            reason = "units_exceed_limit"
        else:
            reason = "insufficient_quota"

        return DeductOutcome(
            allowed=acquired,
            reason=reason,
            limit=rule.amount,
            window_seconds=rule.window_seconds,
            used=count,
            remaining=remaining,
            reset_at=reset_at,
            stamp_s=stamp,
            stats_at_s=stats_at,
            entries=entries,
        )

    def remaining(self, rule_name: str, account: str) -> QueryOutcome:
        key, rule = self.data_key(rule_name, account)
        now = time.time()
        count, reset_at, entries = self._window_snapshot(key, rule, now)
        return QueryOutcome(
            limit=rule.amount,
            window_seconds=rule.window_seconds,
            used=count,
            remaining=max(0, rule.amount - count),
            reset_at=reset_at,
            stats_at_s=now,
            entries=entries,
        )


class UnknownRule(KeyError):
    def __init__(self, name: str, available: list[str]):
        super().__init__(f"unknown rule {name!r}; available: {available}")
        self.name = name
        self.available = available
