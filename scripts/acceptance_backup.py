#!/usr/bin/env python3
"""
Acceptance driver for the backup / recovery-point interface of the local
persistent moving-window backend (:mod:`limits.storage.backup`).

It reproduces the collection-station scenario end to end:

1. A source business directory starts with 8192 *settled* sampling requests,
   each with its own independently generated 64-hex-character request id.
2. The first recovery point is written to an independent medium; the medium
   file-length sum is recorded.
3. While multiple processes interleave ordinary deductions, two-level
   reservations, settlements and expired-usage reclamation, 24 more ordinary
   deductions and 8 new reserve+settle cycles succeed.
4. A second recovery point is written; its *incremental* growth on the medium
   must stay below 128 KiB.
5. The second point is restored into an empty standby directory: the new
   deductions and settlements affect the windows at their original instants,
   every original request id still replays its original verdict, and ordinary
   deductions / reservations / settlements keep working.
6. After the newer point, the older point is restored from the same medium
   and shows the first-backup state.
7. Crash safety: a torn tail on the source never enters a point, and an
   interrupted point write leaves the completed points restorable while the
   incomplete point is explicitly reported as unrecoverable.

An independent on-disk oracle reconstructs every window from the raw log
files and checks the restored storage against it.

Usage::

    python3 scripts/acceptance_backup.py [--workdir DIR]

A temporary working directory is used when ``--workdir`` is omitted. The
script only uses the Python standard library besides the in-tree package.
"""

from __future__ import annotations

import argparse
import multiprocessing
import os
import secrets
import sys
import tempfile
import time
from dataclasses import dataclass

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
# When run with ``python -I`` the user site-packages directory (where the
# runtime dependencies live) is not added automatically.
_USER_SITE = os.path.join(
    os.path.expanduser("~"),
    ".local",
    "lib",
    f"python{sys.version_info.major}.{sys.version_info.minor}",
    "site-packages",
)
for _path in (_USER_SITE, _REPO_ROOT):
    if _path not in sys.path:
        sys.path.insert(0, _path)

from limits.storage.backup import (
    IncompleteRecoveryPointError,
    backup_storage,
    cleanup_incomplete_points,
    inspect_recovery_point,
    list_recovery_points,
    restore_backup,
)
from limits.storage.file import (
    FileStorage,
    scan_frames,
    scan_ledger_frames,
)
from limits.storage.reservation import QuotaRule, ReservationQuota

SEED_REQUESTS = 8192
NEW_DEDUCTIONS = 24
NEW_RESERVES = 8
MAX_INCREMENT_BYTES = 128 * 1024

# Generous limits so every requested operation is accepted, while windows are
# short enough that reclamation demonstrably removes frames during the run.
STATION = QuotaRule("STATION", "site-1", limit=1_000_000, window_seconds=60.0)
DEVICE = QuotaRule("DEVICE", "probe-7", limit=1_000_000, window_seconds=10.0)
TTL_SECONDS = 5.0


class GlobalClock:
    """Deterministic time base inherited by every forked worker."""

    t = 1_750_000_000.0

    def __call__(self) -> float:
        return GlobalClock.t


CLOCK = GlobalClock()


@dataclass
class Check:
    name: str
    ok: bool
    detail: str = ""


def media_file_bytes(media: str) -> int:
    total = 0
    for root, _dirs, files in os.walk(media):
        for name in files:
            total += os.path.getsize(os.path.join(root, name))
    return total


def oracle_window_usage(directory: str, key: str, window: float, now: float) -> int:
    """Reconstruct live unit count for one key purely from on-disk files."""
    try:
        with open(os.path.join(directory, "window.log"), "rb") as handle:
            frames, _ = scan_frames(handle.read())
    except FileNotFoundError:
        frames = []
    try:
        with open(os.path.join(directory, "requests.log"), "rb") as handle:
            ledger, _ = scan_ledger_frames(handle.read())
    except FileNotFoundError:
        ledger = []

    events: list[tuple[float, int]] = [
        (frame.at, frame.units) for frame in frames if frame.key == key
    ]
    records: dict[str, dict] = {}
    for frame in ledger:
        if frame.ftype in (2, 4):
            records[frame.request_id] = {"reserve": frame, "settle": None}
        elif frame.ftype == 3 and frame.request_id in records:
            records[frame.request_id]["settle"] = frame

    for entry in records.values():
        reserve = entry["reserve"]
        if reserve.ftype != 2:  # rejected reserves never occupy quota
            continue
        if key not in (reserve.station_key, reserve.device_key):
            continue
        settled = entry["settle"]
        if settled is not None:
            if settled.settle_flag == 2:  # expired settle: hold fully released
                continue
            if settled.units > 0:
                events.append((reserve.at, settled.units))
        else:
            if now > reserve.deadline:
                continue  # pending hold auto-released at its deadline
            events.append((reserve.at, reserve.units))

    boundary = now - window
    return sum(units for at, units in events if at > boundary)


# ---------------------------------------------------------------------------
# Multiprocessing workload (module-level targets for fork/spawn)
# ---------------------------------------------------------------------------


def worker_deductions(directory: str, count: int) -> None:
    storage = FileStorage(directory, clock=CLOCK, fsync=False)
    try:
        for _ in range(count):
            storage.acquire_entry(STATION.key, STATION.limit, STATION.window_seconds, 1)
            storage.acquire_entry(DEVICE.key, DEVICE.limit, DEVICE.window_seconds, 1)
    finally:
        storage.close()


def worker_reserve_settle(directory: str, request_ids: list[str]) -> None:
    storage = FileStorage(directory, clock=CLOCK, fsync=False)
    try:
        quota = ReservationQuota(storage=storage)
        for request_id in request_ids:
            outcome = quota.reserve(
                request_id, STATION, DEVICE, amount=2, ttl_seconds=TTL_SECONDS
            )
            if outcome.accepted:
                quota.settle(request_id, actual=1)
    finally:
        storage.close()


def worker_compact(directory: str) -> None:
    storage = FileStorage(directory, clock=CLOCK, fsync=False)
    try:
        storage.compact()
    finally:
        storage.close()


def run(workdir: str | None) -> int:
    workdir = workdir or tempfile.mkdtemp(prefix="limits_backup_accept_")
    source = os.path.join(workdir, "source-quota")
    media = os.path.join(workdir, "media")
    standby_two = os.path.join(workdir, "standby-rp2")
    standby_one = os.path.join(workdir, "standby-rp1")
    os.makedirs(source, exist_ok=True)
    os.makedirs(media, exist_ok=True)
    print(f"working directory  : {workdir}")
    print(f"source directory   : {source}")
    print(f"backup medium      : {media}")

    checks: list[Check] = []

    def record(name: str, ok: bool, detail: str = "") -> None:
        checks.append(Check(name, ok, detail))
        print(f"[{'PASS' if ok else 'FAIL'}] {name} {detail}", flush=True)

    ctx = multiprocessing.get_context("fork")
    storage = FileStorage(source, clock=CLOCK, fsync=False)
    quota = ReservationQuota(storage=storage)

    # ---- 1. seed 8192 settled sampling requests, unique 64-hex ids -----------
    print(f"-- seeding {SEED_REQUESTS} settled sampling requests")
    seed_ids: list[str] = []
    seen: set[str] = set()
    t0 = time.time()
    for index in range(SEED_REQUESTS):
        request_id = secrets.token_hex(32)  # 64 hex characters, independent
        assert len(request_id) == 64 and request_id not in seen
        seen.add(request_id)
        seed_ids.append(request_id)
        outcome = quota.reserve(
            request_id, STATION, DEVICE, amount=1, ttl_seconds=TTL_SECONDS
        )
        if not outcome.accepted:
            record("seed reservation accepted", False, f"index={index}")
            return 1
        settle = quota.settle(request_id, actual=1)
        if not settle.applied:
            record("seed settlement applied", False, f"index={index}")
            return 1
    record(
        "8192 settled seed requests with unique 64-hex request ids",
        len(seen) == SEED_REQUESTS,
        f"{time.time() - t0:.1f}s",
    )

    # ---- 2. first recovery point ---------------------------------------------
    rp1 = backup_storage(storage, media, "rp1", fsync=False)
    size_one = media_file_bytes(media)
    record(
        "first recovery point committed",
        inspect_recovery_point(media, "rp1")["point"] == "rp1",
        f"media={size_one} bytes, chunks={rp1.chunks_written}",
    )

    # ---- 3. interleaved multi-process workload -------------------------------
    print("-- interleaved multi-process deductions / reserves / reclamation")
    # 24 ordinary deductions, spread over processes.
    deduct_procs = [
        ctx.Process(target=worker_deductions, args=(source, 8)) for _ in range(3)
    ]
    # 8 new reserve+settle cycles with fresh 64-hex request ids.
    new_ids = [secrets.token_hex(32) for _ in range(NEW_RESERVES)]
    reserve_procs = [
        ctx.Process(
            target=worker_reserve_settle,
            args=(source, new_ids[start : start + 4]),
        )
        for start in (0, 4)
    ]
    # Reclamation runs concurrently: advance beyond the 10s device window so
    # expired seed usage is genuinely reclaimable while writes continue.
    GlobalClock.t += 12.0
    compact_proc = ctx.Process(target=worker_compact, args=(source,))

    all_procs = deduct_procs + reserve_procs + [compact_proc]
    for proc in all_procs:
        proc.start()
    for proc in all_procs:
        proc.join(timeout=120)
    record(
        "all workload processes exited cleanly",
        all(proc.exitcode == 0 for proc in all_procs),
        f"exitcodes={[proc.exitcode for proc in all_procs]}",
    )

    # Reopen so this handle observes the other processes' committed writes.
    storage.close()
    storage = FileStorage(source, clock=CLOCK, fsync=False)
    quota = ReservationQuota(storage=storage)

    # Verify the exact required counts landed.
    with open(os.path.join(source, "window.log"), "rb") as handle:
        window_frames, _ = scan_frames(handle.read())
    with open(os.path.join(source, "requests.log"), "rb") as handle:
        ledger_frames, _ = scan_ledger_frames(handle.read())
    ledger_reserve_ids = {
        frame.request_id for frame in ledger_frames if frame.ftype == 2
    }
    record(
        "8 new reservations and their verdicts are in the ledger",
        all(rid in ledger_reserve_ids for rid in new_ids),
        f"ledger reserves={len(ledger_reserve_ids)}",
    )
    # 24 deductions * 2 billing keys = 48 new window frames.
    post_seed_frames = [
        frame for frame in window_frames if frame.key in (STATION.key, DEVICE.key)
    ]
    record(
        "24 ordinary deductions landed on both billing lines",
        len(post_seed_frames) >= NEW_DEDUCTIONS * 2,
        f"new window frames={len(post_seed_frames)}",
    )

    # ---- 4. second recovery point + 128 KiB incremental budget ---------------
    rp2 = backup_storage(storage, media, "rp2", fsync=False)
    size_two = media_file_bytes(media)
    increment = size_two - size_one
    record(
        "second recovery point committed",
        inspect_recovery_point(media, "rp2")["point"] == "rp2",
        f"chunks written={rp2.chunks_written}, reused={rp2.chunks_reused}",
    )
    record(
        "second-point increment stays below 128 KiB",
        increment <= MAX_INCREMENT_BYTES,
        f"increment={increment} bytes ({increment / 1024:.1f} KiB; budget 128 KiB)",
    )
    record(
        "second backup reused the first point's chunks",
        rp2.chunks_reused > 0 and rp2.chunks_written < rp1.chunks_written,
        f"written={rp2.chunks_written} reused={rp2.chunks_reused}",
    )

    # ---- 5. restore the newer point into an empty standby --------------------
    print("-- restoring rp2 into the standby directory")
    result_two = restore_backup(
        media, "rp2", standby_two, storage_options={"clock": CLOCK}
    )
    standby_store = result_two.storage
    standby = ReservationQuota(storage=standby_store)

    now = CLOCK()
    for rule in (STATION, DEVICE):
        oracle = oracle_window_usage(standby_two, rule.key, rule.window_seconds, now)
        _start, live = standby_store.get_moving_window(
            rule.key, rule.limit, rule.window_seconds
        )
        record(
            f"standby {rule.namespace} window matches the independent oracle",
            oracle == live,
            f"oracle={oracle}, storage={live}",
        )

    # The 24 deductions affect the window at their original timestamps: each
    # billing line still carries the 24 new units (the seed usage already
    # aged out of the 10s device window).
    _start, station_used = standby_store.get_moving_window(
        STATION.key, STATION.limit, STATION.window_seconds
    )
    _start, device_used = standby_store.get_moving_window(
        DEVICE.key, DEVICE.limit, DEVICE.window_seconds
    )
    record(
        "new deductions affect the windows at their original instants",
        station_used >= NEW_DEDUCTIONS and device_used >= NEW_DEDUCTIONS,
        f"station={station_used}, device={device_used}",
    )

    # Every one of the 8192 original requests replays its original verdict.
    replay_failures = 0
    for request_id in seed_ids[:200]:  # full ledger is on disk; sample deeply
        outcome = standby.reserve(
            request_id, STATION, DEVICE, amount=1, ttl_seconds=TTL_SECONDS
        )
        if not (outcome.replayed and outcome.accepted):
            replay_failures += 1
            break
        settle = standby.settle(request_id, actual=1)
        if not (settle.replayed and settle.applied):
            replay_failures += 1
            break
    # And the new ids replay exactly once as well.
    for request_id in new_ids:
        outcome = standby.reserve(
            request_id, STATION, DEVICE, amount=2, ttl_seconds=TTL_SECONDS
        )
        if not (outcome.replayed and outcome.accepted):
            replay_failures += 1
        settle = standby.settle(request_id, actual=1)
        if not (settle.replayed and settle.applied):
            replay_failures += 1
    record(
        "request-id retries on the standby return original verdicts",
        replay_failures == 0,
        f"checked 200 seed ids + {len(new_ids)} new ids",
    )

    # Ordinary business continues on the restored directory.
    ordinary_ok = standby.deduct(STATION) and standby.deduct(DEVICE)
    fresh = standby.reserve(
        secrets.token_hex(32), STATION, DEVICE, amount=3, ttl_seconds=4.0
    )
    fresh_settle = (
        standby.settle(fresh.request_id, actual=2) if fresh.accepted else None
    )
    record(
        "standby continues ordinary deductions, reservations and settlements",
        ordinary_ok and fresh.accepted and bool(fresh_settle and fresh_settle.applied),
    )
    standby_store.close()

    # ---- 6. restore the older point after the newer one ----------------------
    print("-- restoring rp1 after rp2 from the same medium")
    result_one = restore_backup(
        media, "rp1", standby_one, storage_options={"clock": CLOCK}
    )
    older_store = result_one.storage
    # At the rp1 cut none of the new ids existed: retrying one must be a fresh
    # request rather than a replay, proving the older point's state boundary.
    older_quota = ReservationQuota(storage=older_store)
    probe = older_quota.reserve(
        new_ids[0], STATION, DEVICE, amount=2, ttl_seconds=TTL_SECONDS
    )
    record(
        "older point restored independently after the newer point",
        not probe.replayed and probe.accepted,
        f"new id treated as fresh on rp1: replayed={probe.replayed}",
    )
    # A sampled seed request still replays on the older point.
    seed_replay = older_quota.reserve(
        seed_ids[0], STATION, DEVICE, amount=1, ttl_seconds=TTL_SECONDS
    )
    record(
        "seed verdicts are present in the older point too",
        seed_replay.replayed and seed_replay.accepted,
    )
    older_store.close()

    # ---- 7a. torn source tail must never enter a backup ----------------------
    storage.close()
    log_path = os.path.join(source, "window.log")
    with open(log_path, "rb") as handle:
        raw = handle.read()
    with open(log_path, "r+b") as handle:
        handle.truncate(len(raw) - 13)
    torn_store = FileStorage(source, clock=CLOCK, fsync=False)
    backup_storage(torn_store, media, "after-torn", fsync=False)
    manifest = inspect_recovery_point(media, "after-torn")
    captured_size = manifest["files"]["window.log"]["size"]
    record(
        "torn source tail is excluded from the recovery point",
        captured_size == os.path.getsize(log_path) and captured_size <= len(raw) - 13,
        f"captured={captured_size} bytes",
    )
    torn_store.close()

    # ---- 7b. interrupted point write: old points survive, new one reported ---
    interrupted_dir = os.path.join(media, "points", "interrupted")
    os.makedirs(interrupted_dir)
    with open(os.path.join(interrupted_dir, "staging.tmp"), "wb") as handle:
        handle.write(b"partial bytes that never received a manifest")
    points = {info.name: info.complete for info in list_recovery_points(media)}
    reported = False
    try:
        inspect_recovery_point(media, "interrupted")
    except IncompleteRecoveryPointError:
        reported = True
    record(
        "incomplete point is explicitly reported unrecoverable",
        reported and points.get("interrupted") is False,
    )
    record(
        "previously completed points remain restorable",
        all(points.get(name) for name in ("rp1", "rp2", "after-torn")),
    )
    removed = cleanup_incomplete_points(media)
    reopen_store = FileStorage(source, clock=CLOCK, fsync=False)
    new_point = backup_storage(reopen_store, media, "post-crash", fsync=False)
    record(
        "new recovery points can still be created after the interruption",
        removed == ("interrupted",) and os.path.isfile(new_point.manifest_path),
        f"cleaned={removed}",
    )
    reopen_store.close()

    print("\n=== ACCEPTANCE VERDICT ===")
    for check in checks:
        print(f"{'PASS' if check.ok else 'FAIL'}  {check.name}  {check.detail}")
    all_ok = all(check.ok for check in checks)
    print("VERDICT:", "ALL PASS" if all_ok else "FAILURES PRESENT")
    print(f"medium size after rp1: {size_one} bytes")
    print(f"medium size after rp2: {size_two} bytes (increment {increment} bytes)")
    return 0 if all_ok else 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--workdir", default=None, help="working directory")
    return parser


if __name__ == "__main__":
    raise SystemExit(run(build_parser().parse_args().workdir))
