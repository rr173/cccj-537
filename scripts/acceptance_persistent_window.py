#!/usr/bin/env python3
"""
Acceptance scenario for the local persistent moving-window backend
(:mod:`limits.storage.file`).

This script reproduces the field acceptance described with the task:

* one local business directory;
* one read-only snapshot kept open across the whole run;
* two writer paths continuously deducting from 16 fixed accounts;
* every account enforces ``100`` single-unit deductions per any contiguous
  ``1`` second;
* once ``16000`` deductions have been allowed, space reclamation (compaction)
  is completed while the old snapshot is still open and writers keep running;
* the total length of files inside the business directory stays at or below
  ``16 MiB``;
* the old snapshot remains readable and pinned to its opening state/time;
* after the run the directory reopens with a fully valid log whose frames
  satisfy the moving-window invariant.

Usage from a source checkout (dependencies installed in the environment)::

    python3 scripts/acceptance_persistent_window.py --dir /var/lib/collector/quota

A temporary directory is used when ``--dir`` is omitted. The driver journal
(used only by the independent rate oracle) is written next to the business
directory, never inside it.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
import threading
import time

# Allow running straight from a source checkout without installing limits.
_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

from limits.storage.file import FileStorage, can_acquire, scan_frames  # noqa: E402
from limits.strategies import MovingWindowRateLimiter  # noqa: E402
from limits import RateLimitItemPerSecond  # noqa: E402

MIB = 1024 * 1024
SIZE_LIMIT = 16 * MIB


def directory_size(path: str) -> int:
    total = 0
    for root, _dirs, files in os.walk(path):
        for name in files:
            try:
                total += os.path.getsize(os.path.join(root, name))
            except OSError:
                pass
    return total


def sliding_window_max(journal: list[tuple[int, float]], accounts: int, limit: int) -> int:
    """Independent oracle over the driver-side journal."""
    worst = 0
    for ai in range(accounts):
        stamps = sorted(t for a, t in journal if a == ai)
        left = 0
        for right, stamp in enumerate(stamps):
            while stamps[right] - stamps[left] > 1.0 + 1e-6:
                left += 1
            worst = max(worst, right - left + 1)
    return worst


def run(args: argparse.Namespace) -> int:
    directory = args.dir or tempfile.mkdtemp(prefix="limits_persistent_accept_")
    os.makedirs(directory, exist_ok=True)
    journal_path = args.journal or os.path.join(
        os.path.dirname(directory.rstrip("/")) or ".",
        f"{os.path.basename(directory.rstrip('/'))}.journal.jsonl",
    )
    print(f"business directory : {directory}")
    print(f"driver journal     : {journal_path} (outside the business directory)")

    item = RateLimitItemPerSecond(args.limit, multiples=1, namespace="COLLECT")
    accounts = [f"station-{i:02d}" for i in range(args.accounts)]

    checks: list[tuple[str, bool, str]] = []

    def record(name: str, ok: bool, detail: str = "") -> None:
        checks.append((name, ok, detail))
        print(f"[{'PASS' if ok else 'FAIL'}] {name} {detail}", flush=True)

    # Compactor handle; warm each account so the long-lived snapshot has
    # real committed state.
    compactor = FileStorage(directory, fsync=not args.no_fsync)
    warm_limiter = MovingWindowRateLimiter(compactor)
    warm_per_account = 8
    for account in accounts:
        for _ in range(warm_per_account):
            if not warm_limiter.hit(item, account):
                raise RuntimeError(f"warmup deduction rejected for {account}")

    old_snapshot = compactor.snapshot()
    snap_opened_at = old_snapshot.now
    warm_used = old_snapshot.used(item.key_for(accounts[0]), args.limit, args.window)
    record(
        "long-lived snapshot opened with committed warm state",
        warm_used == warm_per_account,
        f"used={warm_used} at={snap_opened_at:.6f}",
    )

    allowed_total = 0
    count_lock = threading.Lock()
    stop_event = threading.Event()
    per_account = [0] * args.accounts
    journal: list[tuple[int, float]] = []
    journal_lock = threading.Lock()
    started = time.time()

    def writer(writer_id: int) -> None:
        storage = FileStorage(directory, fsync=not args.no_fsync)
        limiter = MovingWindowRateLimiter(storage)
        call_index = writer_id
        try:
            while not stop_event.is_set():
                ai = call_index % args.accounts
                call_index += 1
                account = accounts[ai]
                if limiter.hit(item, account):
                    nonlocal allowed_total
                    with count_lock:
                        allowed_total += 1
                        total = allowed_total
                    per_account[ai] += 1
                    with journal_lock:
                        journal.append((ai, time.time()))
                        if len(journal) % 4000 == 0:
                            with open(journal_path, "a", encoding="utf-8") as fh:
                                for record_ai, record_t in journal[-4000:]:
                                    fh.write(json.dumps([record_ai, record_t]) + "\n")
                    if total % 2000 == 0:
                        print(
                            f"  writer-{writer_id}: total_allowed={total} "
                            f"elapsed={time.time() - started:.1f}s",
                            flush=True,
                        )
        finally:
            storage.close()

    writers = [
        threading.Thread(target=writer, args=(wid,), name=f"writer-{wid}", daemon=True)
        for wid in range(args.writers)
    ]
    for thread in writers:
        thread.start()

    while allowed_total < args.target:
        time.sleep(0.2)
    reach_seconds = time.time() - started
    print(
        f"target {args.target} allowed reached in {reach_seconds:.1f}s; "
        f"per-account min={min(per_account)} max={max(per_account)}",
        flush=True,
    )
    record(
        "cumulative allowed deductions reach the target",
        allowed_total >= args.target,
        f"allowed={allowed_total} elapsed={reach_seconds:.1f}s",
    )

    # Reclaim while writers keep writing and the old snapshot stays open.
    size_samples: list[int] = []
    compact_results = []
    overlap_deadline = time.time() + args.overlap_seconds
    while time.time() < overlap_deadline:
        result = compactor.compact()
        compact_results.append(result)
        size_samples.append(directory_size(directory))
        time.sleep(0.05)

    size_at_checkpoint = directory_size(directory)
    size_peak = max(size_samples + [size_at_checkpoint])
    dropped = sum(result.units_dropped for result in compact_results)
    record(
        "compaction completes repeatedly under write overlap",
        bool(compact_results),
        f"rounds={len(compact_results)} units_dropped={dropped} "
        f"last={compact_results[-1] if compact_results else None}",
    )
    record(
        "business directory total length <= 16 MiB",
        size_at_checkpoint <= SIZE_LIMIT,
        f"size={size_at_checkpoint}B ({size_at_checkpoint / MIB:.3f} MiB) "
        f"peak_during_overlap={size_peak}B",
    )

    stats_a0 = old_snapshot.get_window_stats(item, accounts[0])
    second_account = accounts[-1]
    stats_a7 = old_snapshot.get_window_stats(item, second_account)
    pinned_ok = (
        stats_a0.remaining == args.limit - warm_per_account
        and stats_a7.remaining == args.limit - warm_per_account
        and old_snapshot.now == snap_opened_at
    )
    record(
        "old snapshot remains readable and pinned after reclamation",
        pinned_ok,
        f"{accounts[0]}={stats_a0} {second_account}={stats_a7} now={old_snapshot.now:.6f}",
    )

    mid_snapshot = compactor.snapshot()
    mid_account = accounts[min(3, len(accounts) - 1)]
    mid_used = mid_snapshot.used(
        item.key_for(mid_account), args.limit, args.window
    )
    record("additional snapshot opened during ongoing writes", mid_used >= 0,
           f"{mid_account} used={mid_used}")

    stop_event.set()
    for thread in writers:
        thread.join(timeout=30)
    old_snapshot.close()
    mid_snapshot.close()
    compactor.close()

    # Recovery / integrity after the run.
    reopened = FileStorage(directory, fsync=not args.no_fsync)
    raw = open(os.path.join(directory, "window.log"), "rb").read()
    frames, valid_end = scan_frames(raw)
    record("reopened log is a fully valid frame stream", valid_end == len(raw),
           f"frames={len(frames)} valid={valid_end}/{len(raw)}")

    by_key: dict[str, list] = {}
    for frame in frames:
        by_key.setdefault(frame.key, []).append(frame)
    violations = 0
    for key, key_frames in by_key.items():
        prior: list = []
        for frame in key_frames:
            if not can_acquire(prior, args.limit, args.window, 1, frame.at):
                violations += 1
            prior.append(frame)
    record("recovered frames satisfy the moving-window invariant",
           violations == 0, f"keys={len(by_key)} frames={len(frames)} violations={violations}")

    final_size = directory_size(directory)
    record("final directory size <= 16 MiB", final_size <= SIZE_LIMIT,
           f"{final_size} bytes")
    reopened.compact()
    reopened.close()

    with journal_lock:
        tail = journal[(len(journal) // 4000) * 4000 :]
    with open(journal_path, "a", encoding="utf-8") as fh:
        for record_ai, record_t in tail:
            fh.write(json.dumps([record_ai, record_t]) + "\n")

    worst = sliding_window_max(journal, args.accounts, args.limit)
    record(
        "independent oracle: no account exceeds 100 units in any 1s span",
        worst <= args.limit,
        f"worst_observed_1s_count={worst} journal_records={len(journal)}",
    )

    print("\n=== ACCEPTANCE VERDICT ===")
    for name, ok, detail in checks:
        print(f"{'PASS' if ok else 'FAIL'}  {name}  {detail}")
    all_ok = all(ok for _name, ok, _detail in checks)
    print(f"total allowed: {allowed_total}; directory: {directory}")
    print("VERDICT:", "ALL PASS" if all_ok else "FAILURES PRESENT")
    return 0 if all_ok else 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dir", default=None, help="business directory (created if missing)")
    parser.add_argument("--journal", default=None, help="driver journal path")
    parser.add_argument("--accounts", type=int, default=16)
    parser.add_argument("--limit", type=int, default=100)
    parser.add_argument("--window", type=float, default=1.0)
    parser.add_argument("--target", type=int, default=16000)
    parser.add_argument("--writers", type=int, default=2)
    parser.add_argument("--overlap-seconds", type=float, default=2.0)
    parser.add_argument("--no-fsync", action="store_true",
                        help="disable per-commit fsync (faster, not power-loss durable)")
    return parser


if __name__ == "__main__":
    raise SystemExit(run(build_parser().parse_args()))
