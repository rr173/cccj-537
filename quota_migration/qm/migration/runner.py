"""Online migration orchestration for one tenant between two Redis sets.

Protocol summary (see qm/migration/protocol.py and README.md):

1. ``SyncRunner`` publishes ``phase=syncing`` manifests to BOTH Redis
   instances and continuously reconciles every ``<source_prefix>:*`` list into
   ``<target_prefix>:*`` on the target.  The manifest makes every tenant-A app
   instance -- regardless of its reload progress -- enforce on the SOURCE
   authority, so staggered config reloads can never create two competing
   quota counters.
2. The caller reloads the A app instances (independently, at their own pace)
   to point at the target Redis with the tenant-scoped prefix.  The orchestrator
   can wait until every app reports the new configured prefix.
3. ``cutover()`` stops the sync loop, publishes ``barrier``, and calls each app's
   admin barrier endpoint.  Each app blocks new quota operations and drains
   in-flight ones; once ALL apps are barriered the source quota keys are
   quiescent.
4. A final exact reconcile + equality proof copies the frozen source state to
   the target.  The orchestrator publishes ``done`` (authority = target) and
   tells every app to resume.  Queued requests then execute atomically against
   the target history.

The linearization point is the global app barrier; every allowed usage is
therefore accounted in exactly one continuous moving-window history.
"""

from __future__ import annotations

import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Callable

from qm.httpjson import HttpError, http_json, wait_healthz
from . import model, protocol


@dataclass
class MigrationSpec:
    tenant: str
    source_uri: str
    target_uri: str
    source_prefix: str = "LIMITS"
    target_prefix: str = "LIMITS_A"
    epoch: int = 1
    token: str = "quota-migrate-token"
    sync_interval: float = 0.1


class SyncRunner:
    """Background continuous source -> target reconciliation + manifest."""

    def __init__(self, spec: MigrationSpec):
        self.spec = spec
        self.source = model.make_client(spec.source_uri)
        self.target = model.make_client(spec.target_uri)
        self.runner_id = f"sync-{uuid.uuid4().hex[:10]}"
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self.last_stats: dict[str, Any] = {}
        self.ticks = 0
        self.errors: list[str] = []
        self.manifest = protocol.Manifest.syncing(
            tenant=spec.tenant,
            epoch=spec.epoch,
            source_uri=spec.source_uri,
            source_prefix=spec.source_prefix,
            target_uri=spec.target_uri,
            target_prefix=spec.target_prefix,
        )

    def start(self) -> None:
        protocol.clear_control(self.source, self.spec.tenant)
        protocol.clear_control(self.target, self.spec.tenant)
        protocol.publish_manifest_both(self.source, self.target, self.manifest)
        self._thread = threading.Thread(
            target=self._run, name="qm-sync-runner", daemon=True
        )
        self._thread.start()

    def _run(self) -> None:
        while not self._stop.is_set():
            tick_started = time.time()
            try:
                stats = model.reconcile_once(
                    self.source,
                    self.target,
                    self.spec.source_prefix,
                    self.spec.target_prefix,
                )
                self.last_stats = stats.to_dict()
                self.ticks += 1
                protocol.heartbeat_sync_runner(self.source, self.spec.tenant, self.runner_id)
                # Re-publish manifest periodically so a Redis restart / missed
                # write still converges the control plane.
                if self.ticks % 10 == 1:
                    protocol.publish_manifest_both(
                        self.source, self.target, self.manifest
                    )
                if protocol.sync_stop_requested(self.source, self.spec.tenant):
                    break
            except Exception as exc:  # keep the loop alive; record and retry
                self.errors.append(f"{type(exc).__name__}: {exc}")
                if len(self.errors) > 20:
                    self.errors = self.errors[-20:]
            elapsed = time.time() - tick_started
            self._stop.wait(max(0.0, self.spec.sync_interval - elapsed))
        try:
            protocol.clear_sync_runner_heartbeat(self.source, self.spec.tenant)
        except Exception:
            pass

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        protocol.request_sync_stop(self.source, self.spec.tenant, self.spec.epoch)
        if self._thread is not None:
            self._thread.join(timeout=timeout)

    def wait_converged(self, *, stable_ticks: int = 2, timeout: float = 10.0) -> bool:
        """Wait until two consecutive reconciles report no mismatch."""
        deadline = time.time() + timeout
        good = 0
        while time.time() < deadline:
            try:
                ok, _ = model.lists_equal(
                    self.source,
                    self.target,
                    self.spec.source_prefix,
                    self.spec.target_prefix,
                )
                if ok and not self.last_stats.get("mismatches"):
                    good += 1
                    if good >= stable_ticks:
                        return True
                else:
                    good = 0
            except Exception:
                good = 0
            time.sleep(self.spec.sync_interval * 2)
        return False


@dataclass
class CutoverReport:
    barrier_acks: list[dict[str, Any]] = field(default_factory=list)
    final_equal: bool = False
    comparison: list[dict[str, Any]] = field(default_factory=list)
    manifest_done: dict[str, Any] = field(default_factory=dict)
    resume_acks: list[dict[str, Any]] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "barrier_acks": self.barrier_acks,
            "final_equal": self.final_equal,
            "comparison": self.comparison,
            "manifest_done": self.manifest_done,
            "resume_acks": self.resume_acks,
            "warnings": self.warnings,
        }


class MigrationOrchestrator:
    """High-level online migration used by the CLI and the scenario driver."""

    def __init__(self, spec: MigrationSpec):
        self.spec = spec
        self.source = model.make_client(spec.source_uri)
        self.target = model.make_client(spec.target_uri)
        self.runner: SyncRunner | None = None

    # -- phase 1: continuous sync -------------------------------------------
    def start_sync(self) -> SyncRunner:
        self.runner = SyncRunner(self.spec)
        self.runner.start()
        return self.runner

    def wait_for_apps_reloaded(
        self,
        app_urls: list[str],
        *,
        target_prefix: str | None = None,
        target_host: str | None = None,
        timeout: float = 90.0,
        poll: float = 1.0,
        on_check: Callable[[list[dict[str, Any]]], None] | None = None,
    ) -> list[dict[str, Any]]:
        """Block until every app reports the NEW configured Redis/prefix.

        The apps keep serving through the manifest-driven source authority in
        the meantime, so instances may reload at arbitrarily different times.
        """
        target_prefix = target_prefix or self.spec.target_prefix
        deadline = time.time() + timeout
        last_states: list[dict[str, Any]] = []
        while time.time() < deadline:
            states = []
            all_reloaded = True
            for url in app_urls:
                try:
                    state = http_json("GET", f"{url.rstrip('/')}/healthz", timeout=5)
                except HttpError as exc:
                    state = {"url": url, "reachable": False, "error": str(exc)}
                    all_reloaded = False
                cfg = state.get("config") or {}
                authority = state.get("authority") or {}
                state["url"] = url
                state["reachable"] = True
                states.append(state)
                if cfg.get("key_prefix") != target_prefix:
                    all_reloaded = False
                if target_host and cfg.get("redis_host") != target_host:
                    all_reloaded = False
                if authority.get("phase") not in (
                    protocol.PHASE_SYNCING,
                    protocol.PHASE_BARRIER,
                    protocol.PHASE_DONE,
                ):
                    all_reloaded = False
            last_states = states
            if on_check:
                on_check(states)
            if all_reloaded:
                return states
            time.sleep(poll)
        raise TimeoutError(
            f"apps did not all reload to prefix {target_prefix!r} within {timeout}s: "
            f"{last_states}"
        )

    # -- phase 2: barrier cutover -------------------------------------------
    def cutover(
        self,
        app_urls: list[str],
        *,
        barrier_timeout: float = 15.0,
        http_timeout: float = 30.0,
        stop_runner: bool = True,
    ) -> CutoverReport:
        report = CutoverReport()
        spec = self.spec
        manifest = protocol.Manifest.syncing(
            tenant=spec.tenant,
            epoch=spec.epoch,
            source_uri=spec.source_uri,
            source_prefix=spec.source_prefix,
            target_uri=spec.target_uri,
            target_prefix=spec.target_prefix,
        )

        # Stop the background reconciler so it cannot overwrite target state
        # after the apps start writing there.
        if stop_runner and self.runner is not None:
            self.runner.stop()
            self.runner = None
        else:
            protocol.request_sync_stop(self.source, spec.tenant, spec.epoch)
            deadline = time.time() + 5
            while time.time() < deadline and protocol.sync_runner_alive(
                self.source, spec.tenant
            ):
                time.sleep(0.05)

        # Publish barrier manifest (authority remains source).
        manifest.barrier()
        protocol.publish_manifest_both(self.source, self.target, manifest)

        # Global drain barrier across EVERY tenant-A app instance.
        for url in app_urls:
            try:
                ack = http_json(
                    "POST",
                    f"{url.rstrip('/')}/admin/migration/barrier",
                    {"token": spec.token, "epoch": spec.epoch,
                     "timeout": barrier_timeout},
                    timeout=http_timeout,
                    token=spec.token,
                )
                ack["url"] = url
                report.barrier_acks.append(ack)
                if not ack.get("barriered"):
                    report.warnings.append(f"{url} barrier ack incomplete: {ack}")
            except HttpError as exc:
                # Try to resume whatever we can before raising.
                self._resume_all(app_urls, manifest, report)
                raise RuntimeError(f"barrier failed for {url}: {exc}") from exc

        # Source quota keys are now quiescent (all apps drained/blocked).
        # Two final reconcile passes + exact proof.
        model.reconcile_once(
            self.source, self.target, spec.source_prefix, spec.target_prefix
        )
        time.sleep(0.05)
        model.reconcile_once(
            self.source, self.target, spec.source_prefix, spec.target_prefix
        )
        equal, comparison = model.lists_equal(
            self.source, self.target, spec.source_prefix, spec.target_prefix
        )
        report.final_equal = equal
        report.comparison = comparison
        if not equal:
            # Do NOT release apps onto a divergent target; attempt resume to
            # source authority? The barrier manifest still points at source;
            # resume would release apps and they'd resolve... manifest is
            # barrier phase -> source. Resume refreshes manifest (barrier) and
            # opens barrier; router resolves source. Fail loudly.
            self._resume_all(app_urls, manifest, report)
            raise RuntimeError(
                "final source/target comparison mismatch; cutover aborted, "
                "apps remain on source authority"
            )

        # Flip authority to target on both Redis control planes.
        manifest.done()
        protocol.publish_manifest_both(self.source, self.target, manifest)
        report.manifest_done = manifest.to_dict()

        # Release every app; queued requests now execute against target.
        self._resume_all(app_urls, manifest, report, http_timeout=http_timeout)
        return report

    def _resume_all(
        self,
        app_urls: list[str],
        manifest: protocol.Manifest,
        report: CutoverReport,
        *,
        http_timeout: float = 30.0,
    ) -> None:
        for url in app_urls:
            try:
                ack = http_json(
                    "POST",
                    f"{url.rstrip('/')}/admin/migration/resume",
                    {"token": self.spec.token, "epoch": self.spec.epoch},
                    timeout=http_timeout,
                    token=self.spec.token,
                )
                ack["url"] = url
                report.resume_acks.append(ack)
            except HttpError as exc:
                report.warnings.append(f"resume failed for {url}: {exc}")

    def publish_done_without_barrier(self) -> protocol.Manifest:
        """Used by tests/operators that manage app switching themselves."""
        manifest = protocol.Manifest.syncing(
            tenant=self.spec.tenant,
            epoch=self.spec.epoch,
            source_uri=self.spec.source_uri,
            source_prefix=self.spec.source_prefix,
            target_uri=self.spec.target_uri,
            target_prefix=self.spec.target_prefix,
        ).done()
        protocol.publish_manifest_both(self.source, self.target, manifest)
        return manifest
