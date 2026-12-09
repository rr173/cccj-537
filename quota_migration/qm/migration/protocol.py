"""Migration control-plane protocol (manifest + stop/heartbeat).

The manifest is published to BOTH Redis instances so that an app instance,
whatever reload progress it is at, can discover the single current authority
for its tenant:

* ``phase=syncing``  -> all quota operations are served by the SOURCE
  authority (the original Redis + original prefix).  The migrator continuously
  reconciles source -> tenant-scoped target prefix.
* ``phase=barrier``  -> the cutover barrier is being taken; apps block new
  quota operations and drain in-flight ones.
* ``phase=done``     -> the single authority is the TARGET Redis with the
  tenant-scoped prefix.  The old source may then be shut down.

Control keys live under ``QUOTA_MIG:*`` and are distinct from the ``LIMITS:*``
quota data keys, so migrating ``LIMITS:*`` never touches protocol state.
"""

from __future__ import annotations

import json
import time
import uuid
from dataclasses import dataclass, asdict
from typing import Any

import redis

from .model import (
    CONTROL_KEY,
    MANIFEST_KEY,
    SYNC_RUNNER_KEY,
    HEARTBEAT_TTL_MS,
    make_client,
)

PHASE_SYNCING = "syncing"
PHASE_BARRIER = "barrier"
PHASE_DONE = "done"


def manifest_key(tenant: str) -> str:
    return MANIFEST_KEY.format(tenant=tenant)


def control_key(tenant: str) -> str:
    return CONTROL_KEY.format(tenant=tenant)


def sync_runner_key(tenant: str) -> str:
    return SYNC_RUNNER_KEY.format(tenant=tenant)


@dataclass
class Manifest:
    tenant: str
    epoch: int
    phase: str
    source_uri: str
    source_prefix: str
    target_uri: str
    target_prefix: str
    authority_uri: str
    authority_prefix: str
    migrator_id: str = ""
    updated_at_ms: int = 0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "Manifest":
        return cls(
            tenant=data["tenant"],
            epoch=int(data.get("epoch", 1)),
            phase=data["phase"],
            source_uri=data["source_uri"],
            source_prefix=data["source_prefix"],
            target_uri=data["target_uri"],
            target_prefix=data["target_prefix"],
            authority_uri=data["authority_uri"],
            authority_prefix=data["authority_prefix"],
            migrator_id=data.get("migrator_id", ""),
            updated_at_ms=int(data.get("updated_at_ms", 0)),
        )

    @classmethod
    def syncing(cls, tenant, epoch, source_uri, source_prefix, target_uri, target_prefix):
        return cls(
            tenant=tenant,
            epoch=epoch,
            phase=PHASE_SYNCING,
            source_uri=source_uri,
            source_prefix=source_prefix,
            target_uri=target_uri,
            target_prefix=target_prefix,
            authority_uri=source_uri,
            authority_prefix=source_prefix,
            migrator_id=f"mig-{uuid.uuid4().hex[:8]}",
            updated_at_ms=int(time.time() * 1000),
        )

    def barrier(self) -> "Manifest":
        self.phase = PHASE_BARRIER
        # Authority stays on source until the final copy is verified.
        self.authority_uri = self.source_uri
        self.authority_prefix = self.source_prefix
        self.updated_at_ms = int(time.time() * 1000)
        return self

    def done(self) -> "Manifest":
        self.phase = PHASE_DONE
        self.authority_uri = self.target_uri
        self.authority_prefix = self.target_prefix
        self.updated_at_ms = int(time.time() * 1000)
        return self


def publish_manifest(client: redis.Redis, manifest: Manifest) -> None:
    client.set(
        manifest_key(manifest.tenant),
        json.dumps(manifest.to_dict(), ensure_ascii=False),
    )


def publish_manifest_both(
    source: redis.Redis, target: redis.Redis, manifest: Manifest
) -> None:
    publish_manifest(source, manifest)
    publish_manifest(target, manifest)


def read_manifest(client: redis.Redis, tenant: str) -> Manifest | None:
    raw = client.get(manifest_key(tenant))
    if not raw:
        return None
    if isinstance(raw, bytes):
        raw = raw.decode()
    return Manifest.from_dict(json.loads(raw))


def request_sync_stop(client: redis.Redis, tenant: str, epoch: int) -> None:
    client.set(control_key(tenant), f"stop:{epoch}", px=10_000)


def clear_control(client: redis.Redis, tenant: str) -> None:
    client.delete(control_key(tenant))


def sync_stop_requested(client: redis.Redis, tenant: str) -> bool:
    value = client.get(control_key(tenant))
    if isinstance(value, bytes):
        value = value.decode()
    return bool(value and value.startswith("stop"))


def heartbeat_sync_runner(client: redis.Redis, tenant: str, runner_id: str) -> None:
    client.set(sync_runner_key(tenant), runner_id, px=HEARTBEAT_TTL_MS)


def clear_sync_runner_heartbeat(client: redis.Redis, tenant: str) -> None:
    client.delete(sync_runner_key(tenant))


def sync_runner_alive(client: redis.Redis, tenant: str) -> bool:
    return bool(client.exists(sync_runner_key(tenant)))


def clients_for(source_uri: str, target_uri: str):
    return make_client(source_uri), make_client(target_uri)
