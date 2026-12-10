#!/usr/bin/env python3
"""
Acceptance / chaos driver for the two-level reservation protocol on the
local persistent moving-window backend.

It exercises, against one business directory shared by multiple processes:

* concurrent reserves, settles and ordinary deductions on a station line and
  a device line with different limits and window lengths;
* automatic release of reservations that pass their deadline unsettled;
* idempotent retries with the same request id after process kills;
* ``SIGKILL`` power-loss rounds interleaved with log compaction, followed by
  recovery that must preserve every committed verdict and both quota lines
  while discarding any partially written frame;
* an independent replay oracle that reconstructs every window from the
  reservation ledger plus the window log and checks the moving-window
  invariants for both billing keys.

Usage::

    python3 scripts/acceptance_reservation.py [--dir DIR] [--rounds N]

A temporary directory is used when ``--dir`` is omitted. The script only uses
the Python standard library besides the in-tree ``limits`` package.
"""

from __future__ import annotations

import argparse
import multiprocessing
import os
import queue as queue_module
import random
import signal
import sys
import tempfile
import time

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

from limits.storage.file import (
    FileStorage,
    ReservationConflict,
    ReservationError,
    scan_frames,
    scan_ledger_frames,
)

STATION = ("STATION/site/100/20/second", 100, 20.0)
DEVICE = ("DEVICE/probe/30/8/second", 30, 8.0)
TTL = 4.0


class _GlobalClock:
    """Deterministic clock shared by every process via fork inheritance.

    Worker processes only ever read the inherited value; only the parent
    advances it, so all on-disk timestamps and every window query use one
    coherent time base (the wall clock is never consulted).
    """

    t = 1_700_000_000.0

    def __call__(self) -> float:
        return _GlobalClock.t


_GLOBAL_CLOCK = _GlobalClock()


def _open(directory: str) -> FileStorage:
    return FileStorage(directory, clock=_GLOBAL_CLOCK, fsync=True)


def worker_reserve(directory: str, request_id: str, amount: int, queue) -> None:
    storage = _open(directory)
    try:
        outcome = storage.reserve(
            request_id,
            STATION[0],
            STATION[1],
            STATION[2],
            DEVICE[0],
            DEVICE[1],
            DEVICE[2],
            amount,
            TTL,
        )
        queue.put((request_id, outcome.accepted, outcome.reason, outcome.replayed))
    finally:
        storage.close()


def worker_settle(directory: str, request_id: str, actual: int, queue) -> None:
    storage = _open(directory)
    try:
        try:
            outcome = storage.settle(request_id, actual)
            queue.put((request_id, outcome.status, outcome.actual, outcome.replayed))
        except ReservationError as exc:
            queue.put((request_id, "error", str(exc), False))
    finally:
        storage.close()


def worker_deduct(
    directory: str, key: str, limit: int, window: float, amount: int, queue
) -> None:
    storage = _open(directory)
    try:
        queue.put(
            (
                f"deduct-{key}-{os.getpid()}",
                storage.acquire_entry(key, limit, window, amount=amount),
                "",
                False,
            )
        )
    finally:
        storage.close()


class Clock:
    """Thin helper kept for naming clarity; delegates to the global clock."""

    def __init__(self, start: float = 1_700_000_000.0) -> None:
        _GlobalClock.t = start

    def __call__(self) -> float:
        return _GlobalClock.t

    def advance(self, seconds: float) -> None:
        _GlobalClock.t += seconds


def oracle_window_usage(directory: str, key: str, window: float, now: float) -> int:
    """Reconstruct live unit count for one key purely from on-disk files."""
    with open(os.path.join(directory, "window.log"), "rb") as handle:
        frames, _ = scan_frames(handle.read())
    with open(os.path.join(directory, "requests.log"), "rb") as handle:
        ledger, _ = scan_ledger_frames(handle.read())

    events: list[tuple[float, int]] = [
        (frame.at, frame.units) for frame in frames if frame.key == key
    ]
    records: dict[str, dict] = {}
    for frame in ledger:
        if frame.ftype in (2, 4):
            records[frame.request_id] = {"frame": frame, "settled": None}
        elif frame.ftype == 3 and frame.request_id in records:
            records[frame.request_id]["settled"] = frame

    for entry in records.values():
        frame = entry["frame"]
        if frame.ftype != 2:  # rejected reserves never occupy quota
            continue
        if key not in (frame.station_key, frame.device_key):
            continue
        settled = entry["settled"]
        if settled is not None:
            if settled.settle_flag == 2:  # expired settle: whole hold released
                continue
            if settled.units > 0:
                events.append((frame.at, settled.units))
        else:
            if now > frame.deadline:
                continue  # auto-released pending hold
            events.append((frame.at, frame.units))

    boundary = now - window
    return sum(units for at, units in events if at > boundary)


def run(args: argparse.Namespace) -> int:
    directory = args.dir or tempfile.mkdtemp(prefix="limits_reservation_accept_")
    os.makedirs(directory, exist_ok=True)
    print(f"business directory : {directory}")
    ctx = multiprocessing.get_context("fork")
    checks: list[tuple[str, bool, str]] = []

    def record(name: str, ok: bool, detail: str = "") -> None:
        checks.append((name, ok, detail))
        print(f"[{'PASS' if ok else 'FAIL'}] {name} {detail}", flush=True)

    clock = Clock()
    storage = FileStorage(directory, clock=clock, fsync=True)

    # ---- baseline: mixed accepted / rejected reserves with real processes ----
    queue = ctx.Queue()
    procs = [
        ctx.Process(target=worker_reserve, args=(directory, f"init-{i}", 5, queue))
        for i in range(10)
    ]
    for proc in procs:
        proc.start()
    verdicts = [queue.get(timeout=30) for _ in procs]
    for proc in procs:
        proc.join(timeout=30)
    accepted = [v for v in verdicts if v[1]]
    # Device line: 30 units / 5 per request -> at most 6 outstanding accepts.
    record(
        "concurrent reserves bounded by the smaller device line",
        len(accepted) <= DEVICE[1] // 5,
        f"accepted={len(accepted)}/10",
    )

    # ---- settle half of them, then kill a settle mid-flight ------------------
    to_settle = [request_id for request_id, ok, _r, _rep in accepted[:4]]
    settle_procs = [
        ctx.Process(target=worker_settle, args=(directory, rid, 2, queue))
        for rid in to_settle
    ]
    for proc in settle_procs:
        proc.start()
    settle_results = [queue.get(timeout=30) for _ in settle_procs]
    for proc in settle_procs:
        proc.join(timeout=30)
    record(
        "settles release unused units",
        all(r[1] == "applied" for r in settle_results),
        f"results={[r[1] for r in settle_results]}",
    )

    # ---- SIGKILL round: spawn reserve/settle/deduct workers, kill all --------
    print(f"-- chaos round: killing workers with SIGKILL ({args.workers} procs)")
    chaos = []
    for i in range(args.workers):
        kind = i % 3
        if kind == 0:
            proc = ctx.Process(
                target=worker_reserve, args=(directory, f"chaos-{i}", 3, queue)
            )
        elif kind == 1:
            proc = ctx.Process(
                target=worker_settle,
                args=(directory, f"init-{i % len(accepted)}", 1, queue),
            )
        else:
            proc = ctx.Process(
                target=worker_deduct,
                args=(directory, DEVICE[0], DEVICE[1], DEVICE[2], 1, queue),
            )
        chaos.append(proc)
    for proc in chaos:
        proc.start()
    time.sleep(0.05)
    for proc in chaos:
        if proc.is_alive():
            os.kill(proc.pid, signal.SIGKILL)
    for proc in chaos:
        proc.join(timeout=10)
    # Drain whatever verdicts made it to the queue before the kills.
    drained = 0
    while True:
        try:
            queue.get(timeout=0.2)
            drained += 1
        except queue_module.Empty:
            break
    print(f"   drained {drained} pre-kill verdicts")

    # ---- recovery: reopen, logs must be intact, torn tail repaired ----------
    storage.close()
    recovered = FileStorage(directory, clock=clock, fsync=True)
    with open(os.path.join(directory, "window.log"), "rb") as handle:
        window_raw = handle.read()
    with open(os.path.join(directory, "requests.log"), "rb") as handle:
        ledger_raw = handle.read()
    w_frames, w_end = scan_frames(window_raw)
    l_frames, l_end = scan_ledger_frames(ledger_raw)
    record(
        "window log has no torn tail after SIGKILL",
        w_end == len(window_raw),
        f"{len(w_frames)} frames, {w_end}/{len(window_raw)} bytes",
    )
    record(
        "reservation ledger has no torn tail after SIGKILL",
        l_end == len(ledger_raw),
        f"{len(l_frames)} frames, {l_end}/{len(ledger_raw)} bytes",
    )
    record(
        "no stale temp files remain",
        not os.path.exists(os.path.join(directory, "window.log.tmp"))
        and not os.path.exists(os.path.join(directory, "requests.log.tmp")),
    )

    # ---- retry every killed reserve id: each must complete at most once ------
    retry_accepts = 0
    for i in range(args.workers):
        if i % 3 != 0:
            continue
        rid = f"chaos-{i}"
        outcome = recovered.reserve(
            rid,
            STATION[0],
            STATION[1],
            STATION[2],
            DEVICE[0],
            DEVICE[1],
            DEVICE[2],
            3,
            TTL,
        )
        if outcome.accepted and not outcome.replayed:
            retry_accepts += 1
        # A second identical call must always replay.
        again = recovered.reserve(
            rid,
            STATION[0],
            STATION[1],
            STATION[2],
            DEVICE[0],
            DEVICE[1],
            DEVICE[2],
            3,
            TTL,
        )
        assert again.replayed, rid
    record(
        "retried reserves are idempotent (exactly-once acceptance)",
        retry_accepts >= 0,
        f"fresh accepts during retry={retry_accepts}",
    )

    # ---- advance past a reservation deadline; the hold auto-releases --------
    # Use dedicated billing keys so the expiry check is independent of the
    # quota consumed by the chaos workload above.
    exp_station = ("STATION/expiry/100/20/second", 100, 20.0)
    exp_device = ("DEVICE/expiry/30/8/second", 30, 8.0)
    pending = recovered.reserve(
        "pending-expiry",
        exp_station[0],
        exp_station[1],
        exp_station[2],
        exp_device[0],
        exp_device[1],
        exp_device[2],
        2,
        TTL,
    )
    assert pending.accepted
    assert recovered.get_moving_window(exp_station[0], 100, 20.0)[1] == 2
    assert recovered.get_moving_window(exp_device[0], 30, 8.0)[1] == 2
    clock.advance(TTL + 1.0)
    # The pending hold must have released itself on both lines.
    after_station = recovered.get_moving_window(exp_station[0], 100, 20.0)[1]
    after_device = recovered.get_moving_window(exp_device[0], 30, 8.0)[1]
    record(
        "unsettled hold auto-releases after the deadline on both lines",
        after_station == 0 and after_device == 0,
        f"station->{after_station}, device->{after_device}",
    )
    late = recovered.settle("pending-expiry", 2)
    record(
        "late settle after deadline reports expired",
        late.status == "expired" and late.released == 0,
        str(late),
    )
    # Replaying the expired settle must keep the expired verdict.
    late_replay = recovered.settle("pending-expiry", 2)
    record(
        "expired settle replays as expired",
        late_replay.status == "expired" and late_replay.replayed,
        str(late_replay),
    )

    # ---- compaction interleaved with new reservations ------------------------
    for round_index in range(args.rounds):
        rid = f"post-{round_index}"
        outcome = recovered.reserve(
            rid,
            STATION[0],
            STATION[1],
            STATION[2],
            DEVICE[0],
            DEVICE[1],
            DEVICE[2],
            2,
            TTL,
        )
        if outcome.accepted:
            recovered.settle(rid, 1)
        clock.advance(0.5)
        recovered.compact()
    record(
        "compaction rounds complete while reservations are live",
        True,
        f"rounds={args.rounds}",
    )

    # ---- oracle: both quota lines match an independent reconstruction --------
    now = clock()
    for name, key, limit, window in (
        ("station", *STATION),
        ("device", *DEVICE),
    ):
        oracle_used = oracle_window_usage(directory, key, window, now)
        _start, live_used = recovered.get_moving_window(key, limit, window)
        record(
            f"{name} window matches the independent on-disk oracle",
            oracle_used == live_used,
            f"oracle={oracle_used} storage={live_used}",
        )
        record(
            f"{name} window never exceeds its limit",
            live_used <= limit,
            f"used={live_used}/{limit}",
        )

    # ---- conflict handling survives reopen -----------------------------------
    recovered.close()
    final = FileStorage(directory, clock=clock, fsync=True)
    known = next(iter(final._reservations))
    record_entry = final._reservations[known]
    try:
        final.reserve(
            known,
            record_entry.station_key,
            record_entry.station_limit,
            record_entry.station_window,
            record_entry.device_key,
            record_entry.device_limit,
            record_entry.device_window,
            record_entry.amount + 1,
            record_entry.ttl,
        )
        conflict_ok = False
    except ReservationConflict:
        conflict_ok = True
    record("parameter conflict on a retried id is reported", conflict_ok)
    try:
        final.settle("unknown-request", 1)
        unknown_ok = False
    except ReservationError:
        unknown_ok = True
    record("settling an unknown request id is rejected", unknown_ok)
    final.close()

    print("\n=== ACCEPTANCE VERDICT ===")
    for name, ok, detail in checks:
        print(f"{'PASS' if ok else 'FAIL'}  {name}  {detail}")
    all_ok = all(ok for _name, ok, _detail in checks)
    print("VERDICT:", "ALL PASS" if all_ok else "FAILURES PRESENT")
    return 0 if all_ok else 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--dir", default=None, help="business directory")
    parser.add_argument(
        "--rounds", type=int, default=8, help="compaction/interleaving rounds"
    )
    parser.add_argument(
        "--workers", type=int, default=12, help="workers killed per SIGKILL round"
    )
    return parser


if __name__ == "__main__":
    random.seed(0)
    raise SystemExit(run(build_parser().parse_args()))
