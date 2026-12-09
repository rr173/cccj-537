"""Manifest-driven authority router with the cutover barrier.

Each app instance owns a *configured* backend (its current ``REDIS_URI`` /
``KEY_PREFIX`` from environment or admin config reload).  While a migration is
active it also follows the migration manifest published to its configured
Redis, so an instance that has already been reloaded to the target still
enforces on the source authority until the global barrier cutover completes.

The barrier is an in-process gate shared by all quota requests: entering the
barrier blocks new operations and waits for in-flight ones to drain; resuming
re-resolves the authority (now the target) and releases the queue.
"""

from __future__ import annotations

import threading
import time
from contextlib import contextmanager
from typing import Iterator

import redis

from qm.config import AppConfig
from qm.limits_backend import LimitsQuotaBackend
from qm.migration import protocol


class BarrierTimeout(RuntimeError):
    pass


class MigrationRouter:
    def __init__(self, config: AppConfig):
        self.config = config
        self._lock = threading.RLock()
        self.configured = LimitsQuotaBackend(
            config.redis_uri, config.key_prefix, config.rules
        )
        self._backends: dict[tuple[str, str], LimitsQuotaBackend] = {}
        self._ctl = self._make_ctl(config.redis_uri)
        self.manifest: protocol.Manifest | None = None

        self.barrier_open = threading.Event()
        self.barrier_open.set()
        self._inflight = 0
        self._inflight_lock = threading.Lock()

        self._poll_stop = threading.Event()
        self._poll_thread = threading.Thread(
            target=self._poll_loop, name="qm-manifest-poll", daemon=True
        )
        self._poll_thread.start()
        self.refresh_manifest()

    @staticmethod
    def _make_ctl(uri: str) -> redis.Redis:
        return redis.Redis.from_url(
            uri,
            decode_responses=True,
            socket_timeout=5,
            socket_connect_timeout=3,
            health_check_interval=30,
        )

    # -- manifest -------------------------------------------------------------
    def refresh_manifest(self) -> protocol.Manifest | None:
        with self._lock:
            try:
                self.manifest = protocol.read_manifest(self._ctl, self.config.tenant_id)
            except Exception:
                # Control plane unavailable right now; keep the last manifest.
                pass
            return self.manifest

    def _poll_loop(self) -> None:
        while not self._poll_stop.wait(0.2):
            self.refresh_manifest()

    def stop(self) -> None:
        self._poll_stop.set()

    def apply_config_patch(self, patch: dict) -> list[str]:
        changed = self.config.apply_dict(patch)
        with self._lock:
            if any(k in changed for k in ("redis_uri", "key_prefix")):
                self.configured.rebind(
                    uri=self.config.redis_uri, key_prefix=self.config.key_prefix
                )
                try:
                    self._ctl.close()
                except Exception:
                    pass
                self._ctl = self._make_ctl(self.config.redis_uri)
                self.manifest = None
                self.refresh_manifest()
            if "rules" in changed:
                self.configured.rules = self.config.rules
                for backend in self._backends.values():
                    backend.rules = self.config.rules
        return changed

    def reload_config_file(self) -> list[str]:
        changed = self.config.reload_file()
        if changed:
            return self.apply_config_patch({k: getattr(self.config, k) for k in changed})
        return changed

    # -- authority resolution ------------------------------------------------
    def _backend_for(self, uri: str, prefix: str) -> LimitsQuotaBackend:
        key = (uri, prefix)
        backend = self._backends.get(key)
        if backend is None:
            backend = LimitsQuotaBackend(uri, prefix, self.config.rules)
            self._backends[key] = backend
        return backend

    def resolve(self) -> LimitsQuotaBackend:
        with self._lock:
            manifest = self.manifest
            if manifest is not None:
                if manifest.phase in (
                    protocol.PHASE_SYNCING,
                    protocol.PHASE_BARRIER,
                ):
                    return self._backend_for(
                        manifest.authority_uri, manifest.authority_prefix
                    )
                if manifest.phase == protocol.PHASE_DONE:
                    return self._backend_for(
                        manifest.authority_uri, manifest.authority_prefix
                    )
            return self.configured

    def authority_descriptor(self) -> dict:
        with self._lock:
            manifest = self.manifest
            backend = self.resolve()
            return {
                "phase": manifest.phase if manifest else "none",
                "epoch": manifest.epoch if manifest else 0,
                "uri": backend.uri,
                "prefix": backend.key_prefix,
                "migrator_id": manifest.migrator_id if manifest else "",
            }

    # -- barrier --------------------------------------------------------------
    @contextmanager
    def operation(self, *, barrier_wait_timeout: float = 60.0) -> Iterator[LimitsQuotaBackend]:
        if not self.barrier_open.wait(timeout=barrier_wait_timeout):
            raise BarrierTimeout("migration barrier did not open in time")
        with self._inflight_lock:
            self._inflight += 1
        try:
            yield self.resolve()
        finally:
            with self._inflight_lock:
                self._inflight -= 1

    def enter_barrier(self, drain_timeout: float = 15.0) -> dict:
        self.barrier_open.clear()
        deadline = time.time() + drain_timeout
        while True:
            with self._inflight_lock:
                inflight = self._inflight
            if inflight == 0:
                return {"barriered": True, "inflight": 0}
            if time.time() >= deadline:
                return {"barriered": False, "inflight": inflight}
            time.sleep(0.005)

    def exit_barrier(self) -> dict:
        self.refresh_manifest()
        self.barrier_open.set()
        return {"resumed": True, "authority": self.authority_descriptor()}

    def state(self) -> dict:
        return {
            "ok": True,
            "tenant": self.config.tenant_id,
            "instance_id": self.config.instance_id,
            "config": self.config.public(),
            "authority": self.authority_descriptor(),
            "barrier_open": self.barrier_open.is_set(),
            "inflight": self._inflight,
        }
