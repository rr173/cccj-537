"""Redis key model and faithful state transfer for the limits moving window.

A tenant's quota state lives under one limits ``key_prefix`` (default
``LIMITS``) on its own Redis.  After merging two tenants onto one Redis the
migrator places the moved tenant under a *tenant-scoped* prefix
(``LIMITS_A``) while the destination tenant keeps ``LIMITS``.  Same account
names / same rules therefore map to distinct keys::

    source : LIMITS:COLLECT/station-7/10/1/minute      (tenant A, 8 entries)
    target : LIMITS_A:COLLECT/station-7/10/1/minute     (tenant A migrated)
    target : LIMITS:COLLECT/station-7/10/1/minute       (tenant B, 2 entries)

The moving-window state is a LIST of absolute timestamp strings.  Copying the
raw list members (not re-stamping them) preserves every usage's original
window expiry (``stamp + window_seconds``).
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass, asdict
from typing import Any, Iterable

import redis


# Control-plane keys live under this prefix and are never migrated as quota
# data (quota data always lives under a limits key_prefix such as LIMITS).
CONTROL_PREFIX = "QUOTA_MIG"
MANIFEST_KEY = f"{CONTROL_PREFIX}:tenant:{{tenant}}:manifest"
CONTROL_KEY = f"{CONTROL_PREFIX}:tenant:{{tenant}}:control"
SYNC_RUNNER_KEY = f"{CONTROL_PREFIX}:tenant:{{tenant}}:sync-runner"
HEARTBEAT_TTL_MS = 3000


def make_client(uri: str, *, decode_responses: bool = True) -> redis.Redis:
    return redis.Redis.from_url(
        uri,
        decode_responses=decode_responses,
        socket_timeout=10,
        socket_connect_timeout=5,
        health_check_interval=30,
    )


def data_pattern(prefix: str) -> str:
    return f"{prefix}:*"


def map_key(key: str, source_prefix: str, target_prefix: str) -> str:
    """Map ``<source_prefix>:<rest>`` to ``<target_prefix>:<rest>``."""
    src_marker = f"{source_prefix}:"
    if not key.startswith(src_marker):
        raise ValueError(
            f"key {key!r} does not start with prefix marker {src_marker!r}"
        )
    return f"{target_prefix}:{key[len(src_marker):]}"


def iter_data_keys(client: redis.Redis, prefix: str) -> list[str]:
    return list(client.scan_iter(match=data_pattern(prefix), count=1000))


@dataclass
class CopiedKey:
    source_key: str
    target_key: str
    key_type: str
    length: int
    ttl_seconds: int
    equal: bool = False


def copy_key(
    source: redis.Redis,
    target: redis.Redis,
    source_key: str,
    target_key: str,
) -> CopiedKey:
    """Copy one key faithfully.

    Lists (the limits moving-window structure) are copied member-for-member
    in stored order with the source TTL.  Other types use DUMP/RESTORE so the
    migrator is not limited to lists.
    """
    key_type = source.type(source_key)
    ttl = source.ttl(source_key)

    if key_type == "list":
        values = source.lrange(source_key, 0, -1)
        pipe = target.pipeline()
        pipe.delete(target_key)
        if values:
            pipe.rpush(target_key, *values)
        if ttl is not None and ttl > 0:
            pipe.expire(target_key, ttl)
        elif ttl == -1:
            # Source key has no expiry; keep the destination persistent too.
            pipe.persist(target_key)
        pipe.execute()
        target_values = target.lrange(target_key, 0, -1)
        equal = list(values) == list(target_values)
        return CopiedKey(
            source_key=source_key,
            target_key=target_key,
            key_type="list",
            length=len(values),
            ttl_seconds=int(ttl) if ttl and ttl > 0 else 0,
            equal=equal,
        )

    # Generic path: DUMP/RESTORE with REPLACE.
    dumped = source.dump(source_key)
    if dumped is None:
        target.delete(target_key)
        return CopiedKey(source_key, target_key, str(key_type), 0, 0, True)
    restore_ttl = int(ttl) * 1000 if ttl and ttl > 0 else 0
    target.restore(target_key, restore_ttl, dumped, replace=True)
    return CopiedKey(
        source_key=source_key,
        target_key=target_key,
        key_type=str(key_type),
        length=0,
        ttl_seconds=int(ttl) if ttl and ttl > 0 else 0,
        equal=True,
    )


@dataclass
class ReconcileStats:
    copied: int = 0
    keys: list[CopiedKey] = None  # type: ignore[assignment]
    removed_target_keys: int = 0
    mismatches: list[str] = None  # type: ignore[assignment]

    def __post_init__(self) -> None:
        if self.keys is None:
            self.keys = []
        if self.mismatches is None:
            self.mismatches = []

    def to_dict(self) -> dict[str, Any]:
        return {
            "copied": self.copied,
            "removed_target_keys": self.removed_target_keys,
            "mismatches": self.mismatches,
            "keys": [asdict(k) for k in self.keys],
        }


def reconcile_once(
    source: redis.Redis,
    target: redis.Redis,
    source_prefix: str,
    target_prefix: str,
    *,
    remove_orphans: bool = True,
) -> ReconcileStats:
    """Make the target tenant prefix a faithful replica of the source prefix.

    The sync phase is safe because the migration manifest forces every app
    instance of the moving tenant to keep enforcing on the SOURCE authority;
    the target prefix is written only by the migrator until the barrier
    cutover.
    """
    stats = ReconcileStats()
    source_keys = iter_data_keys(source, source_prefix)
    mapped: set[str] = set()

    for src_key in source_keys:
        dst_key = map_key(src_key, source_prefix, target_prefix)
        mapped.add(dst_key)
        copied = copy_key(source, target, src_key, dst_key)
        stats.keys.append(copied)
        stats.copied += 1
        if not copied.equal:
            stats.mismatches.append(src_key)

    if remove_orphans:
        for dst_key in iter_data_keys(target, target_prefix):
            if dst_key not in mapped:
                target.delete(dst_key)
                stats.removed_target_keys += 1

    return stats


def lists_equal(
    source: redis.Redis,
    target: redis.Redis,
    source_prefix: str,
    target_prefix: str,
) -> tuple[bool, list[dict[str, Any]]]:
    """Exact comparison of every mapped list after the final catch-up."""
    report: list[dict[str, Any]] = []
    ok = True
    for src_key in iter_data_keys(source, source_prefix):
        dst_key = map_key(src_key, source_prefix, target_prefix)
        s_vals = source.lrange(src_key, 0, -1)
        t_vals = target.lrange(dst_key, 0, -1)
        same = list(s_vals) == list(t_vals)
        ok = ok and same
        report.append(
            {
                "source_key": src_key,
                "target_key": dst_key,
                "source_len": len(s_vals),
                "target_len": len(t_vals),
                "equal": same,
                "source_values": [v.decode() if isinstance(v, bytes) else v for v in s_vals],
                "target_values": [v.decode() if isinstance(v, bytes) else v for v in t_vals],
            }
        )
    return ok, report


def snapshot_prefix(client: redis.Redis, prefix: str) -> dict[str, Any]:
    """Dump all keys under a prefix as JSON-safe evidence."""
    out: dict[str, Any] = {"prefix": prefix, "taken_at_ms": int(time.time() * 1000), "keys": []}
    for key in iter_data_keys(client, prefix):
        ktype = client.type(key)
        entry: dict[str, Any] = {"key": key, "type": ktype, "ttl": client.ttl(key)}
        if ktype == "list":
            entry["values"] = [
                v.decode() if isinstance(v, bytes) else v
                for v in client.lrange(key, 0, -1)
            ]
        elif ktype == "string":
            value = client.get(key)
            entry["value"] = value.decode() if isinstance(value, bytes) else value
        out["keys"].append(entry)
    return out


def write_json(path: str, payload: Any) -> None:
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, ensure_ascii=False, indent=2)
