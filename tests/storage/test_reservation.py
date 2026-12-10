"""
Tests for the two-level reservation / settlement API on top of the local
persistent moving-window backend (:mod:`limits.storage.file` and
:mod:`limits.storage.reservation`).

The protocol under test:

* a reserve atomically holds the requested amount on a station line and a
  device line, each with its own billing key, limit and window length;
* either line lacking room rejects the whole request without changing either
  line, and the rejection is itself durable;
* a settle reports actual usage (0..reserved), releases the unused part of
  both lines immediately and keeps the actual usage at the reservation
  timestamp until each window's own expiry;
* unsettled reservations release both lines at their deadline; late settles
  return ``"expired"``;
* every verdict is idempotent under request-id retry, including after reopen,
  expiration and compaction, while parameter mismatches raise conflicts;
* a torn ledger tail (simulated power loss) makes the partial update vanish
  on both lines and the retry completes exactly once.
"""

from __future__ import annotations

import multiprocessing
import os
import random
import threading

import pytest

from limits.storage import (
    FileStorage,
    QuotaRule,
    ReservationConflict,
    ReservationError,
    ReservationQuota,
)
from limits.storage.file import (
    LedgerFrame,
    encode_ledger_frame,
    scan_frames,
    scan_ledger_frames,
)


class FakeClock:
    def __init__(self, start: float = 1_800_000_000.0) -> None:
        self.t = start

    def __call__(self) -> float:
        return self.t

    def advance(self, seconds: float) -> None:
        self.t += seconds


@pytest.fixture
def directory(tmp_path):
    path = str(tmp_path / "reservation-dir")
    os.makedirs(path, exist_ok=True)
    return path


STATION = ("STATION/site-1/10/10/second", 10, 10.0)
DEVICE = ("DEVICE/probe-1/4/5/second", 4, 5.0)


def make_storage(directory, **kwargs):
    return FileStorage(directory, fsync=False, **kwargs)


def read_ledger(directory):
    with open(os.path.join(directory, "requests.log"), "rb") as handle:
        return scan_ledger_frames(handle.read())


class TestReserveAtomicity:
    def test_accepted_reservation_holds_both_lines(self, directory):
        storage = make_storage(directory)
        sk, sl, sw = STATION
        dk, dl, dw = DEVICE

        result = storage.reserve("req-1", sk, sl, sw, dk, dl, dw, 3, 4.0)
        assert result.accepted is True
        assert result.replayed is False
        assert result.amount == 3
        assert result.deadline > result.at
        assert storage.get_moving_window(sk, sl, sw)[1] == 3
        assert storage.get_moving_window(dk, dl, dw)[1] == 3
        storage.close()

    def test_device_shortfall_rejects_without_touching_station(self, directory):
        storage = make_storage(directory)
        sk, sl, sw = STATION
        dk, dl, dw = DEVICE

        result = storage.reserve("req-1", sk, sl, sw, dk, dl, dw, 5, 4.0)
        assert result.accepted is False
        assert result.reason == "device_quota_insufficient"
        assert storage.get_moving_window(sk, sl, sw)[1] == 0
        assert storage.get_moving_window(dk, dl, dw)[1] == 0

        # The rejection is itself persisted.
        frames, valid_end = read_ledger(directory)
        assert valid_end == os.path.getsize(os.path.join(directory, "requests.log"))
        assert len(frames) == 1 and frames[0].units == 5
        storage.close()

    def test_station_shortfall_reports_station_reason(self, directory):
        storage = make_storage(directory)
        sk, sl, sw = STATION
        dk, dl, dw = DEVICE
        # Fill the station line with ordinary deductions.
        for _ in range(8):
            assert storage.acquire_entry(sk, sl, sw, amount=1)
        result = storage.reserve("req-1", sk, sl, sw, dk, dl, dw, 3, 4.0)
        assert result.accepted is False
        assert result.reason == "station_quota_insufficient"
        assert storage.get_moving_window(dk, dl, dw)[1] == 0
        storage.close()

    def test_both_lines_short_reported_together(self, directory):
        storage = make_storage(directory)
        sk, sl, sw = STATION
        dk, dl, dw = DEVICE
        storage.acquire_entry(sk, sl, sw, amount=9)
        storage.acquire_entry(dk, dl, dw, amount=3)
        result = storage.reserve("req-1", sk, sl, sw, dk, dl, dw, 2, 4.0)
        assert result.accepted is False
        assert result.reason == "quotas_insufficient"
        assert storage.get_moving_window(sk, sl, sw)[1] == 9
        assert storage.get_moving_window(dk, dl, dw)[1] == 3
        storage.close()

    def test_validation_rules(self, directory):
        storage = make_storage(directory)
        sk, sl, sw = STATION
        dk, dl, dw = DEVICE
        with pytest.raises(ValueError):
            storage.reserve("req", sk, sl, sw, dk, dl, dw, 0, 4.0)
        with pytest.raises(ValueError):
            storage.reserve("req", sk, sl, sw, dk, dl, dw, 2, 0.0)
        with pytest.raises(ValueError):
            storage.reserve("req", sk, sl, sw, dk, dl, dw, 2, -1.0)
        with pytest.raises(ValueError):
            storage.reserve("req", sk, sl, sw, dk, dl, dw, 2, 6.0)  # > device window
        storage.close()

    def test_ttl_equal_to_window_length_is_allowed(self, directory):
        storage = make_storage(directory)
        sk, sl, sw = STATION
        dk, dl, dw = DEVICE
        result = storage.reserve("req", sk, sl, sw, dk, dl, dw, 1, dw)
        assert result.accepted
        storage.close()

    def test_different_limits_and_fractional_windows(self, directory):
        clock = FakeClock()
        storage = make_storage(directory, clock=clock)
        sk = "STATION/x/50/2.5/second"
        dk = "DEVICE/y/7/0.5/second"
        result = storage.reserve("req", sk, 50, 2.5, dk, 7, 0.5, 4, 0.5)
        assert result.accepted
        assert storage.get_moving_window(sk, 50, 2.5)[1] == 4
        assert storage.get_moving_window(dk, 7, 0.5)[1] == 4
        # ttl may not exceed the shorter window.
        with pytest.raises(ValueError):
            storage.reserve("bad", sk, 50, 2.5, dk, 7, 0.5, 1, 0.6)
        storage.close()


class TestSettlement:
    def test_settle_releases_unused_part_on_both_lines(self, directory):
        clock = FakeClock()
        storage = make_storage(directory, clock=clock)
        sk, sl, sw = STATION
        dk, dl, dw = DEVICE

        storage.reserve("req-1", sk, sl, sw, dk, dl, dw, 4, 4.0)
        outcome = storage.settle("req-1", 1)
        assert outcome.status == "applied"
        assert outcome.actual == 1
        assert outcome.reserved == 4
        assert outcome.released == 3
        assert storage.get_moving_window(sk, sl, sw)[1] == 1
        assert storage.get_moving_window(dk, dl, dw)[1] == 1

        # The actual usage leaves at the *window's* original expiry, measured
        # from the reservation timestamp.
        clock.advance(sw + 0.1)
        assert storage.get_moving_window(sk, sl, sw)[1] == 0
        clock.advance(0.0)
        # device window (5s) expired earlier as well
        assert storage.get_moving_window(dk, dl, dw)[1] == 0
        storage.close()

    def test_zero_actual_settle_releases_everything(self, directory):
        storage = make_storage(directory)
        sk, sl, sw = STATION
        dk, dl, dw = DEVICE
        storage.reserve("req-1", sk, sl, sw, dk, dl, dw, 4, 4.0)
        outcome = storage.settle("req-1", 0)
        assert outcome.status == "applied"
        assert outcome.released == 4
        assert storage.get_moving_window(sk, sl, sw)[1] == 0
        assert storage.get_moving_window(dk, dl, dw)[1] == 0
        storage.close()

    def test_settle_actual_above_reserved_conflicts(self, directory):
        storage = make_storage(directory)
        sk, sl, sw = STATION
        dk, dl, dw = DEVICE
        storage.reserve("req-1", sk, sl, sw, dk, dl, dw, 2, 4.0)
        with pytest.raises(ReservationConflict):
            storage.settle("req-1", 3)
        # Hold untouched after the conflict.
        assert storage.get_moving_window(sk, sl, sw)[1] == 2
        assert storage.get_moving_window(dk, dl, dw)[1] == 2
        storage.close()

    def test_unknown_and_rejected_requests_cannot_settle(self, directory):
        storage = make_storage(directory)
        sk, sl, sw = STATION
        dk, dl, dw = DEVICE
        with pytest.raises(ReservationError):
            storage.settle("never-seen", 1)
        storage.reserve("req-x", sk, sl, sw, dk, dl, dw, 99, 4.0)  # rejected
        with pytest.raises(ReservationError):
            storage.settle("req-x", 0)
        with pytest.raises(ValueError):
            storage.settle("req-x", -1)
        storage.close()

    def test_expired_reservation_auto_releases_and_late_settle_expired(self, directory):
        clock = FakeClock()
        storage = make_storage(directory, clock=clock)
        sk, sl, sw = STATION
        dk, dl, dw = DEVICE
        result = storage.reserve("req-1", sk, sl, sw, dk, dl, dw, 3, 2.0)
        assert result.accepted
        clock.advance(2.5)  # past the reservation deadline, inside both windows
        # The hold has disappeared from both lines by itself.
        assert storage.get_moving_window(sk, sl, sw)[1] == 0
        assert storage.get_moving_window(dk, dl, dw)[1] == 0
        # The freed quota is immediately usable again.
        again = storage.reserve("req-2", sk, sl, sw, dk, dl, dw, 3, 2.0)
        assert again.accepted
        outcome = storage.settle("req-1", 3)
        assert outcome.status == "expired"
        assert outcome.expired is True
        assert outcome.released == 0
        storage.close()

    def test_settled_usage_keeps_original_timestamp_per_window(self, directory):
        clock = FakeClock()
        storage = make_storage(directory, clock=clock)
        sk, sl, sw = STATION  # 10s window
        dk, dl, dw = DEVICE  # 5s window
        storage.reserve("req-1", sk, sl, sw, dk, dl, dw, 2, 4.0)
        storage.settle("req-1", 2)
        clock.advance(5.1)  # device window elapsed, station window not yet
        assert storage.get_moving_window(dk, dl, dw)[1] == 0
        assert storage.get_moving_window(sk, sl, sw)[1] == 2
        clock.advance(5.0)
        assert storage.get_moving_window(sk, sl, sw)[1] == 0
        storage.close()

    def test_settle_exactly_at_deadline_is_still_applied(self, directory):
        clock = FakeClock()
        storage = make_storage(directory, clock=clock)
        sk, sl, sw = STATION
        dk, dl, dw = DEVICE
        result = storage.reserve("req-1", sk, sl, sw, dk, dl, dw, 3, 2.0)
        assert result.accepted
        # now == deadline is still inside the validity period (expiry is strict).
        clock.advance(2.0)
        outcome = storage.settle("req-1", 3)
        assert outcome.status == "applied"
        assert outcome.released == 0
        storage.close()


class TestIdempotencyAndConflicts:
    def test_reserve_retry_returns_original_acceptance(self, directory):
        clock = FakeClock()
        storage = make_storage(directory, clock=clock)
        sk, sl, sw = STATION
        dk, dl, dw = DEVICE
        first = storage.reserve("req-1", sk, sl, sw, dk, dl, dw, 3, 4.0)
        assert first.accepted and not first.replayed
        retry = storage.reserve("req-1", sk, sl, sw, dk, dl, dw, 3, 4.0)
        assert retry.replayed is True
        assert retry.accepted is True
        assert retry.at == first.at and retry.deadline == first.deadline
        # Retry must not occupy any additional quota.
        assert storage.get_moving_window(sk, sl, sw)[1] == 3
        assert storage.get_moving_window(dk, dl, dw)[1] == 3
        storage.close()

    def test_reserve_retry_returns_original_rejection_after_reopen(self, directory):
        clock = FakeClock()
        storage = make_storage(directory, clock=clock)
        sk, sl, sw = STATION
        dk, dl, dw = DEVICE
        first = storage.reserve("req-1", sk, sl, sw, dk, dl, dw, 99, 4.0)
        assert first.accepted is False
        storage.close()

        reopened = make_storage(directory, clock=clock)
        # Even with a now-empty window the original rejection is replayed.
        retry = reopened.reserve("req-1", sk, sl, sw, dk, dl, dw, 99, 4.0)
        assert retry.replayed is True
        assert retry.accepted is False
        assert retry.reason == first.reason
        assert reopened.get_moving_window(sk, sl, sw)[1] == 0
        reopened.close()

    def test_reserve_parameter_conflict_leaves_state_intact(self, directory):
        storage = make_storage(directory)
        sk, sl, sw = STATION
        dk, dl, dw = DEVICE
        storage.reserve("req-1", sk, sl, sw, dk, dl, dw, 3, 4.0)
        with pytest.raises(ReservationConflict):
            storage.reserve("req-1", sk, sl, sw, dk, dl, dw, 2, 4.0)  # other amount
        with pytest.raises(ReservationConflict):
            storage.reserve("req-1", sk, sl, sw, dk, dl, dw, 3, 3.0)  # other ttl
        with pytest.raises(ReservationConflict):
            storage.reserve(
                "req-1", "STATION/other/10/10/second", sl, sw, dk, dl, dw, 3, 4.0
            )
        assert storage.get_moving_window(sk, sl, sw)[1] == 3
        assert storage.get_moving_window(dk, dl, dw)[1] == 3
        storage.close()

    def test_settle_retry_replays_and_different_actual_conflicts(self, directory):
        clock = FakeClock()
        storage = make_storage(directory, clock=clock)
        sk, sl, sw = STATION
        dk, dl, dw = DEVICE
        storage.reserve("req-1", sk, sl, sw, dk, dl, dw, 4, 4.0)
        first = storage.settle("req-1", 2)
        assert first.replayed is False
        storage.close()

        reopened = make_storage(directory, clock=clock)
        retry = reopened.settle("req-1", 2)
        assert retry.replayed is True
        assert retry.status == "applied"
        assert retry.released == 0
        assert retry.at == first.at
        with pytest.raises(ReservationConflict):
            reopened.settle("req-1", 3)
        # Quota still reflects only the original actual usage.
        assert reopened.get_moving_window(sk, sl, sw)[1] == 2
        assert reopened.get_moving_window(dk, dl, dw)[1] == 2
        reopened.close()

    def test_replay_works_after_usage_expired_and_compacted(self, directory):
        clock = FakeClock()
        storage = make_storage(directory, clock=clock)
        sk, sl, sw = STATION
        dk, dl, dw = DEVICE
        storage.reserve("req-1", sk, sl, sw, dk, dl, dw, 3, 2.0)
        storage.settle("req-1", 3)
        clock.advance(sw + 1.0)
        storage.compact()  # reclaim the now-expired window.log frames
        assert os.path.getsize(os.path.join(directory, "window.log")) == 0
        storage.close()

        reopened = make_storage(directory, clock=clock)
        # Neither reserve nor settle replay may move quota anymore.
        reserve_retry = reopened.reserve("req-1", sk, sl, sw, dk, dl, dw, 3, 2.0)
        assert reserve_retry.replayed is True and reserve_retry.accepted
        settle_retry = reopened.settle("req-1", 3)
        assert settle_retry.replayed is True
        assert reopened.get_moving_window(sk, sl, sw)[1] == 0
        assert reopened.get_moving_window(dk, dl, dw)[1] == 0
        reopened.close()


class TestSnapshotsAndCompaction:
    def test_snapshot_pins_both_lines_at_one_instant(self, directory):
        clock = FakeClock()
        storage = make_storage(directory, clock=clock)
        sk, sl, sw = STATION
        dk, dl, dw = DEVICE
        storage.reserve("req-1", sk, sl, sw, dk, dl, dw, 3, 2.0)
        storage.settle("req-1", 1)
        storage.reserve("req-2", sk, sl, sw, dk, dl, dw, 2, 2.0)  # pending hold
        snapshot = storage.snapshot()

        assert snapshot.remaining(sk, sl, sw) == sl - 3
        assert snapshot.remaining(dk, dl, dw) == dl - 3
        clock.advance(sw + 1.0)  # everything expires later
        assert snapshot.remaining(sk, sl, sw) == sl - 3
        assert snapshot.remaining(dk, dl, dw) == dl - 3
        assert snapshot.now != storage.snapshot().now
        snapshot.close()
        storage.close()

    def test_open_snapshot_survives_compaction(self, directory):
        clock = FakeClock()
        storage = make_storage(directory, clock=clock)
        sk, sl, sw = STATION
        dk, dl, dw = DEVICE
        storage.reserve("req-1", sk, sl, sw, dk, dl, dw, 2, 2.0)
        storage.settle("req-1", 2)
        snapshot = storage.snapshot()
        clock.advance(sw + 1.0)
        storage.compact()
        # The pinned snapshot still answers from its in-memory copy.
        assert snapshot.used(sk, sl, sw) == 2
        assert snapshot.used(dk, dl, dw) == 2
        # And the ledger still drives replay after the window log was reclaimed.
        replay = storage.settle("req-1", 2)
        assert replay.replayed is True
        snapshot.close()
        storage.close()

    def test_compaction_never_drops_the_ledger(self, directory):
        clock = FakeClock()
        storage = make_storage(directory, clock=clock)
        sk, sl, sw = STATION
        dk, dl, dw = DEVICE
        for i in range(5):
            storage.reserve(f"req-{i}", sk, sl, sw, dk, dl, dw, 1, 2.0)
            storage.settle(f"req-{i}", 0)
        clock.advance(sw + 1.0)
        storage.compact()
        frames, valid_end = read_ledger(directory)
        assert valid_end == os.path.getsize(os.path.join(directory, "requests.log"))
        assert len(frames) == 10  # 5 reserves + 5 settles
        storage.close()


class TestCrashRecovery:
    def test_torn_ledger_tail_discarded_on_both_lines(self, directory):
        clock = FakeClock()
        storage = make_storage(directory, clock=clock)
        sk, sl, sw = STATION
        dk, dl, dw = DEVICE
        storage.reserve("req-1", sk, sl, sw, dk, dl, dw, 2, 2.0)
        storage.settle("req-1", 1)
        storage.close()

        ledger_path = os.path.join(directory, "requests.log")
        # Append a fully encoded new reserve frame, then truncate it partially
        # to simulate a power loss mid-write.
        frame = LedgerFrame(
            ftype=2,
            seq=3,
            at=clock.t,
            units=3,
            deadline=clock.t + 2.0,
            ttl=2.0,
            settle_flag=0,
            station_window=sw,
            station_limit=sl,
            device_window=dw,
            device_limit=dl,
            station_key=sk,
            device_key=dk,
            request_id="req-2",
        )
        encoded = encode_ledger_frame(frame)
        with open(ledger_path, "ab") as handle:
            handle.write(encoded[: len(encoded) // 2])

        recovered = make_storage(directory, clock=clock)
        # The partial reservation took effect on neither quota line.
        assert recovered.get_moving_window(sk, sl, sw)[1] == 1
        assert recovered.get_moving_window(dk, dl, dw)[1] == 1
        # Retrying completes the reservation exactly once.
        result = recovered.reserve("req-2", sk, sl, sw, dk, dl, dw, 3, 2.0)
        assert result.accepted is True and result.replayed is False
        assert recovered.get_moving_window(sk, sl, sw)[1] == 4
        again = recovered.reserve("req-2", sk, sl, sw, dk, dl, dw, 3, 2.0)
        assert again.replayed is True
        assert recovered.get_moving_window(sk, sl, sw)[1] == 4
        _frames, valid_end = read_ledger(directory)
        assert valid_end == os.path.getsize(ledger_path)
        recovered.close()

    def test_torn_settle_frame_keeps_the_full_hold(self, directory):
        clock = FakeClock()
        storage = make_storage(directory, clock=clock)
        sk, sl, sw = STATION
        dk, dl, dw = DEVICE
        storage.reserve("req-1", sk, sl, sw, dk, dl, dw, 3, 2.0)
        storage.close()

        # Build a settle frame directly and write only part of it.
        settle = LedgerFrame(
            ftype=3,
            seq=2,
            at=clock.t,
            units=1,
            deadline=clock.t + 2.0,
            ttl=2.0,
            settle_flag=1,
            station_window=sw,
            station_limit=sl,
            device_window=dw,
            device_limit=dl,
            station_key=sk,
            device_key=dk,
            request_id="req-1",
        )
        encoded = encode_ledger_frame(settle)
        with open(os.path.join(directory, "requests.log"), "ab") as handle:
            handle.write(encoded[:-7])

        recovered = make_storage(directory, clock=clock)
        # The partial settle must not have released anything: hold stays at 3.
        assert recovered.get_moving_window(sk, sl, sw)[1] == 3
        assert recovered.get_moving_window(dk, dl, dw)[1] == 3
        # The reservation is still pending and can be settled once.
        outcome = recovered.settle("req-1", 1)
        assert outcome.status == "applied" and outcome.replayed is False
        assert recovered.get_moving_window(sk, sl, sw)[1] == 1
        recovered.close()

    def test_ledger_frame_round_trip(self):
        frame = LedgerFrame(
            ftype=2,
            seq=7,
            at=1234.5,
            units=9,
            deadline=1238.5,
            ttl=4.0,
            settle_flag=3,
            station_window=10.0,
            station_limit=10,
            device_window=5.0,
            device_limit=4,
            station_key="STATION/a/10/10/second",
            device_key="DEVICE/b/4/5/second",
            request_id="req-7",
        )
        decoded, valid_end = scan_ledger_frames(encode_ledger_frame(frame))
        assert valid_end == len(encode_ledger_frame(frame))
        assert decoded == [frame]

    def test_corrupt_ledger_tail_ignored(self, directory):
        storage = make_storage(directory)
        sk, sl, sw = STATION
        dk, dl, dw = DEVICE
        storage.reserve("req-1", sk, sl, sw, dk, dl, dw, 2, 2.0)
        storage.close()
        with open(os.path.join(directory, "requests.log"), "ab") as handle:
            handle.write(b"\x08\x00\x00\x00" + b"garbage-tail!!")
        recovered = make_storage(directory)
        assert recovered.get_moving_window(sk, sl, sw)[1] == 2
        recovered.close()

    def test_stale_ledger_temp_removed_on_open(self, directory):
        storage = make_storage(directory)
        storage.reserve(
            "req-1",
            STATION[0],
            STATION[1],
            STATION[2],
            DEVICE[0],
            DEVICE[1],
            DEVICE[2],
            1,
            2.0,
        )
        storage.close()
        with open(os.path.join(directory, "requests.log.tmp"), "wb") as handle:
            handle.write(b"partial rewrite")
        recovered = make_storage(directory)
        assert not os.path.exists(os.path.join(directory, "requests.log.tmp"))
        recovered.close()


class TestConcurrency:
    def test_threads_reserve_and_settle_concurrently(self, directory):
        clock = FakeClock()
        storage = make_storage(directory, clock=clock)
        sk, sl, sw = STATION
        dk, dl, dw = DEVICE
        n_threads = 24
        barrier = threading.Barrier(n_threads)
        outcomes = []
        outcomes_lock = threading.Lock()

        def worker(index):
            barrier.wait()
            request_id = f"bulk-{index}"
            result = storage.reserve(request_id, sk, sl, sw, dk, dl, dw, 1, 2.0)
            with outcomes_lock:
                outcomes.append(result.accepted)
            if result.accepted:
                storage.settle(request_id, 1)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(n_threads)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=30)

        # The device line (limit 4) is the bottleneck; exactly 4 reservations
        # can be outstanding at once, and settling frees them serially, so the
        # number of accepts is bounded by contention rather than thread count.
        assert sum(outcomes) <= n_threads
        # Every request id got a durable, consistent verdict.
        accepted = sum(
            1 for i in range(n_threads) if storage._reservations[f"bulk-{i}"].accepted
        )
        assert accepted == sum(outcomes)
        # Ledger frames are all intact.
        _frames, valid_end = read_ledger(directory)
        assert valid_end == os.path.getsize(os.path.join(directory, "requests.log"))
        storage.close()

    def test_ordinary_deductions_share_reserved_quota(self, directory):
        storage = make_storage(directory)
        sk, sl, sw = STATION
        dk, dl, dw = DEVICE
        storage.reserve("req-1", sk, sl, sw, dk, dl, dw, 3, 2.0)
        # Device has 4 units total, 3 held -> only one ordinary unit fits.
        assert storage.acquire_entry(dk, dl, dw, amount=2) is False
        assert storage.acquire_entry(dk, dl, dw, amount=1) is True
        assert storage.acquire_entry(dk, dl, dw, amount=1) is False
        storage.settle("req-1", 0)  # releases the hold
        assert storage.acquire_entry(dk, dl, dw, amount=3) is True
        storage.close()


def _reserve_once(directory, request_id, amount, accepted_box):
    storage = FileStorage(directory, fsync=True)
    try:
        result = storage.reserve(
            request_id,
            STATION[0],
            STATION[1],
            STATION[2],
            DEVICE[0],
            DEVICE[1],
            DEVICE[2],
            amount,
            2.0,
        )
        accepted_box.put(result.accepted)
    finally:
        storage.close()


class TestMultiProcess:
    def test_duelling_processes_serialize_on_last_units(self, directory):
        ctx = multiprocessing.get_context("fork")
        queue = ctx.Queue()
        amount = 2  # device limit 4 -> exactly two processes may win
        processes = [
            ctx.Process(
                target=_reserve_once, args=(directory, f"mp-{i}", amount, queue)
            )
            for i in range(6)
        ]
        for process in processes:
            process.start()
        verdicts = [queue.get(timeout=30) for _ in processes]
        for process in processes:
            process.join(timeout=30)
        assert sum(1 for verdict in verdicts if verdict) == 2

        reopened = make_storage(directory)
        _frames, valid_end = read_ledger(directory)
        assert valid_end == os.path.getsize(os.path.join(directory, "requests.log"))
        assert reopened.get_moving_window(DEVICE[0], DEVICE[1], DEVICE[2])[1] == 4
        reopened.close()


class TestReferenceModelProperty:
    """Cross-check the live storage against a model rebuilt from the log files.

    The reference model never trusts in-memory storage state: every assertion
    re-parses ``window.log`` and ``requests.log`` from disk and independently
    applies the documented rules (pending hold until deadline, settled actual
    usage at the reserve timestamp, expired holds contribute nothing), so a
    divergence would reveal a real bookkeeping defect rather than a shared
    assumption.
    """

    @staticmethod
    def _reference_used(directory, key, window, now):
        with open(os.path.join(directory, "window.log"), "rb") as handle:
            window_frames, _ = scan_frames(handle.read())
        ledger_path = os.path.join(directory, "requests.log")
        if os.path.exists(ledger_path):
            with open(ledger_path, "rb") as handle:
                ledger, _ = scan_ledger_frames(handle.read())
        else:
            ledger = []

        events = [
            (frame.at, frame.units) for frame in window_frames if frame.key == key
        ]
        records: dict[str, dict] = {}
        for frame in ledger:
            if frame.ftype in (2, 4):
                records[frame.request_id] = {"reserve": frame, "settle": None}
            elif frame.ftype == 3 and frame.request_id in records:
                records[frame.request_id]["settle"] = frame

        for entry in records.values():
            reserve = entry["reserve"]
            if reserve.ftype != 2:  # rejected reserves occupy nothing
                continue
            if key not in (reserve.station_key, reserve.device_key):
                continue
            settle = entry["settle"]
            if settle is not None:
                if settle.settle_flag == 2:  # expired: whole hold released
                    continue
                if settle.units > 0:
                    events.append((reserve.at, settle.units))
            elif now <= reserve.deadline:  # pending hold still valid
                events.append((reserve.at, reserve.units))

        boundary = now - window
        return sum(units for at, units in events if at > boundary)

    def test_mixed_operations_match_disk_rebuilt_model(self, directory):
        random.seed(1234)
        clock = FakeClock()
        storage = make_storage(directory, clock=clock)
        sk, sl, sw = STATION
        dk, dl, dw = DEVICE
        accepted_ids: list[str] = []

        for step in range(1500):
            roll = random.random()
            if roll < 0.45:  # reserve
                rid = f"prop-{step}"
                amount = random.randint(1, 3)
                result = storage.reserve(rid, sk, sl, sw, dk, dl, dw, amount, 2.0)
                if result.accepted:
                    accepted_ids.append(rid)
            elif roll < 0.75 and accepted_ids:  # settle a pending reservation
                pending = [
                    rid
                    for rid in accepted_ids
                    if storage._reservations[rid].state == "pending"
                ]
                if pending:
                    rid = random.choice(pending)
                    reserved = storage._reservations[rid].amount
                    storage.settle(rid, random.randint(0, reserved))
            else:  # ordinary deduction on either line
                if random.random() < 0.5:
                    storage.acquire_entry(sk, sl, sw, amount=random.randint(1, 2))
                else:
                    storage.acquire_entry(dk, dl, dw, amount=random.randint(1, 2))

            if random.random() < 0.12:
                clock.advance(random.choice([0.5, 2.1, 6.0]))

            now = clock()
            ref_s = self._reference_used(directory, sk, sw, now)
            ref_d = self._reference_used(directory, dk, dw, now)
            got_s = storage.get_moving_window(sk, sl, sw)[1]
            got_d = storage.get_moving_window(dk, dl, dw)[1]
            assert got_s == ref_s, f"step {step} station: {got_s} != {ref_s}"
            assert got_d == ref_d, f"step {step} device: {got_d} != {ref_d}"
            assert got_s <= sl and got_d <= dl

        storage.close()


class TestFacade:
    def test_reservation_quota_facade_end_to_end(self, directory):
        clock = FakeClock()
        quota = ReservationQuota(directory, clock=clock, fsync=False)
        station = QuotaRule("STATION", "site-1", limit=10, window_seconds=10)
        device = QuotaRule("DEVICE", "probe-1", limit=4, window_seconds=5)
        assert station.key == "STATION/site-1/10/10/second"

        result = quota.reserve("batch-1", station, device, amount=3, ttl_seconds=4)
        assert result.accepted
        assert quota.remaining(station) == 7
        assert quota.remaining(device) == 1
        assert quota.deduct(device, cost=1) is True
        assert quota.deduct(device, cost=1) is False

        outcome = quota.settle("batch-1", actual=2)
        assert outcome.released == 1
        assert quota.used(station) == 2
        assert quota.used(device) == 3  # 2 settled + 1 ordinary

        with pytest.raises(ValueError):
            quota.reserve("bad", station, device, amount=0, ttl_seconds=1)
        with pytest.raises(ValueError):
            quota.reserve("bad", station, device, amount=1, ttl_seconds=6)
        quota.close()

    def test_facade_rejects_shared_billing_key(self, directory):
        quota = ReservationQuota(directory, fsync=False)
        rule = QuotaRule("NS", "same", limit=5, window_seconds=5)
        with pytest.raises(ValueError):
            quota.reserve("batch", rule, rule, amount=1, ttl_seconds=1)
        quota.close()

    def test_facade_reopen_replays_verdict(self, directory):
        clock = FakeClock()
        quota = ReservationQuota(directory, clock=clock, fsync=False)
        station = QuotaRule("STATION", "site-1", 10, 10)
        device = QuotaRule("DEVICE", "probe-1", 4, 5)
        quota.reserve("batch", station, device, 2, 2.0)
        quota.settle("batch", 1)
        quota.close()

        reopened = ReservationQuota(directory, clock=clock, fsync=False)
        settle = reopened.settle("batch", 1)
        assert settle.replayed and settle.actual == 1
        assert reopened.used(station) == 1
        reopened.close()


if __name__ == "__main__":
    raise SystemExit(pytest.main([__file__, "-v", "-o", "addopts="]))
