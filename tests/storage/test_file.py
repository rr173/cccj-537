"""
Tests for the local directory-backed persistent moving-window storage
(:mod:`limits.storage.file`).

The heavy 16-account / 16000-allowed acceptance scenario lives in
``scripts/acceptance_persistent_window.py`` and is exercised separately.
"""

from __future__ import annotations

import os
import threading
import time

import pytest

from limits import RateLimitItemPerSecond
from limits.storage import FileStorage, storage_from_string
from limits.storage.file import scan_frames
from limits.storage.persistent import PersistentMovingWindow


class FakeClock:
    """Deterministic epoch clock shared by a store and its reopen."""

    def __init__(self, start: float = 1_800_000_000.0) -> None:
        self.t = start

    def __call__(self) -> float:
        return self.t

    def advance(self, seconds: float) -> None:
        self.t += seconds


@pytest.fixture
def directory(tmp_path):
    path = str(tmp_path / "quota-dir")
    os.makedirs(path, exist_ok=True)
    return path


def read_log(directory: str) -> bytes:
    with open(os.path.join(directory, "window.log"), "rb") as handle:
        return handle.read()


def make_item(limit: int = 100, namespace: str = "COLLECT") -> RateLimitItemPerSecond:
    return RateLimitItemPerSecond(limit, namespace=namespace)


class TestFileStorageSemantics:
    def test_uri_factory_and_limiter_integration(self, directory):
        storage = storage_from_string(f"file://{directory}")
        assert isinstance(storage, FileStorage)
        item = make_item(3)
        key = item.key_for("account-1")

        assert storage.acquire_entry(key, 3, 1) is True
        assert storage.acquire_entry(key, 3, 1) is True
        assert storage.acquire_entry(key, 3, 1) is True
        assert storage.acquire_entry(key, 3, 1) is False

        start, count = storage.get_moving_window(key, 3, 1)
        assert count == 3
        assert start > 0
        storage.close()

    @pytest.mark.parametrize("scheme", ["file", "dir", "directory", "local", "persistent"])
    def test_registered_schemes(self, directory, scheme):
        storage = storage_from_string(f"{scheme}://{directory}")
        assert isinstance(storage, FileStorage)
        assert storage.check() is True
        storage.close()

    def test_plain_directory_path_accepted(self, directory):
        storage = FileStorage(directory)
        assert storage.directory == os.path.abspath(directory) or storage.directory == directory
        storage.close()

    def test_persistence_reopen_keeps_original_expiry(self, directory):
        clock = FakeClock()
        item = make_item(2)
        key = item.key_for("station-7")

        storage = FileStorage(directory, clock=clock)
        assert storage.acquire_entry(key, 2, 1) is True
        assert storage.acquire_entry(key, 2, 1) is True
        assert storage.acquire_entry(key, 2, 1) is False
        stamp = scan_frames(read_log(directory))[0][0].at
        storage.close()

        reopened = FileStorage(directory, clock=clock)
        start, count = reopened.get_moving_window(key, 2, 1)
        assert count == 2
        assert start == stamp  # original timestamp, hence original expiry
        assert reopened.acquire_entry(key, 2, 1) is False

        clock.advance(0.5)
        assert reopened.get_moving_window(key, 2, 1)[1] == 2
        clock.advance(0.6)  # total 1.1s > window
        assert reopened.get_moving_window(key, 2, 1)[1] == 0
        assert reopened.acquire_entry(key, 2, 1) is True
        reopened.close()

    def test_rejected_deductions_are_not_persisted(self, directory):
        storage = FileStorage(directory, fsync=False)
        key = "COLLECT/rej/2/1/second"
        assert storage.acquire_entry(key, 2, 60)
        assert storage.acquire_entry(key, 2, 60)
        assert storage.acquire_entry(key, 2, 60) is False
        assert storage.acquire_entry(key, 2, 60, amount=5) is False
        storage.close()

        raw = read_log(directory)
        frames, valid_end = scan_frames(raw)
        assert len(frames) == 2
        assert valid_end == len(raw)

    def test_cost_batch_matches_position_rule(self, directory):
        storage = FileStorage(directory, fsync=False)
        key = "COLLECT/cost/10/1/minute"
        assert storage.acquire_entry(key, 10, 60, amount=11) is False
        assert storage.acquire_entry(key, 10, 60, amount=1) is True
        assert storage.acquire_entry(key, 10, 60, amount=10) is False
        storage.close()

    def test_thread_race_shared_handle_last_unit(self, directory):
        clock = FakeClock()
        storage = FileStorage(directory, clock=clock)
        key = "race/shared/1/60"
        n_threads = 32
        barrier = threading.Barrier(n_threads)
        outcomes: list[bool] = []
        outcomes_lock = threading.Lock()

        def worker():
            barrier.wait()
            result = storage.acquire_entry(key, 1, 60)
            with outcomes_lock:
                outcomes.append(result)

        threads = [threading.Thread(target=worker) for _ in range(n_threads)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=30)

        assert sum(1 for result in outcomes if result) == 1
        storage.close()

        reopened = FileStorage(directory, clock=clock)
        assert reopened.get_moving_window(key, 1, 60)[1] == 1
        assert reopened.acquire_entry(key, 1, 60) is False
        reopened.close()

    def test_thread_race_separate_handles(self, directory):
        clock = FakeClock()
        key = "race/per-handle/5/60"
        n_threads = 24
        barrier = threading.Barrier(n_threads)
        outcomes: list[bool] = []
        outcomes_lock = threading.Lock()

        def worker():
            handle = FileStorage(directory, clock=clock)
            try:
                barrier.wait()
                result = handle.acquire_entry(key, 5, 60)
                with outcomes_lock:
                    outcomes.append(result)
            finally:
                handle.close()

        threads = [threading.Thread(target=worker) for _ in range(n_threads)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=30)

        assert sum(1 for result in outcomes if result) == 5
        raw = read_log(directory)
        frames, valid_end = scan_frames(raw)
        assert len(frames) == 5
        assert valid_end == len(raw)

    def test_torn_tail_is_discarded_and_repaired(self, directory):
        storage = FileStorage(directory, fsync=False)
        key = "torn/acc/100/30"
        for _ in range(3):
            assert storage.acquire_entry(key, 100, 30)
        storage.close()

        log_path = os.path.join(directory, "window.log")
        raw = read_log(directory)
        with open(log_path, "r+b") as handle:
            handle.truncate(len(raw) - 9)  # partial last frame

        recovered = FileStorage(directory, fsync=False)
        assert recovered.get_moving_window(key, 100, 30)[1] == 2
        assert recovered.acquire_entry(key, 100, 30) is True
        recovered.close()

        frames, valid_end = scan_frames(read_log(directory))
        assert len(frames) == 3
        assert valid_end == os.path.getsize(log_path)

    def test_garbage_tail_ignored(self, directory):
        storage = FileStorage(directory, fsync=False)
        key = "garbage/acc/100/30"
        for _ in range(2):
            storage.acquire_entry(key, 100, 30)
        storage.close()
        with open(os.path.join(directory, "window.log"), "ab") as handle:
            handle.write(b"\x05\x00\x00\x00" + b"not-a-valid-frame-tail")

        recovered = FileStorage(directory, fsync=False)
        assert recovered.get_moving_window(key, 100, 30)[1] == 2
        recovered.close()

    def test_stale_compaction_temp_removed(self, directory):
        storage = FileStorage(directory, fsync=False)
        storage.acquire_entry("tmp/key/1/30", 100, 30)
        storage.close()
        with open(os.path.join(directory, "window.log.tmp"), "wb") as handle:
            handle.write(b"partial compaction output")

        recovered = FileStorage(directory, fsync=False)
        assert recovered.get_moving_window("tmp/key/1/30", 100, 30)[1] == 1
        assert not os.path.exists(os.path.join(directory, "window.log.tmp"))
        recovered.close()


class TestSnapshots:
    def test_snapshot_pins_state_and_window_time(self, directory):
        clock = FakeClock()
        storage = FileStorage(directory, clock=clock, fsync=False)
        item = make_item(100)
        key_a = item.key_for("a")
        key_b = item.key_for("b")

        for _ in range(5):
            storage.acquire_entry(key_a, 100, 1)
        snapshot = storage.snapshot()
        pinned = snapshot.now

        for _ in range(10):
            storage.acquire_entry(key_a, 100, 1)
        for _ in range(3):
            storage.acquire_entry(key_b, 100, 1)

        # Same snapshot, different accounts and later wall time: same instant.
        assert snapshot.remaining(key_a, 100, 1) == 95
        time.sleep(0.01)
        assert snapshot.remaining(key_b, 100, 1) == 100
        assert snapshot.remaining(key_a, 100, 1) == 95
        assert snapshot.now == pinned
        assert snapshot.get_window_stats(item, "a").remaining == 95

        clock.advance(2.0)
        assert snapshot.remaining(key_a, 100, 1) == 95  # immune to expiry
        assert storage.get_moving_window(key_a, 100, 1)[1] == 0

        snapshot.close()
        with pytest.raises(RuntimeError):
            snapshot.remaining(key_a, 100, 1)
        storage.close()

    def test_multiple_snapshots_close_independence(self, directory):
        storage = FileStorage(directory, fsync=False)
        key = "snap/multi/100/1"
        storage.acquire_entry(key, 100, 1)
        snap1 = storage.snapshot()
        snap2 = storage.snapshot()
        storage.acquire_entry(key, 100, 1)
        snap3 = storage.snapshot()

        assert snap1.used(key, 100, 1) == 1
        assert snap2.used(key, 100, 1) == 1
        assert snap3.used(key, 100, 1) == 2

        snap1.close()
        assert snap2.used(key, 100, 1) == 1
        assert snap3.used(key, 100, 1) == 2
        snap2.close()
        snap3.close()
        storage.close()

    def test_snapshot_survives_compaction(self, directory):
        clock = FakeClock()
        storage = FileStorage(directory, clock=clock, fsync=False)
        key = "compact/acc/1000/1"
        for _ in range(200):
            storage.acquire_entry(key, 1000, 1)
        snapshot = storage.snapshot()

        clock.advance(1.2)
        result = storage.compact()
        assert result.units_dropped == 200
        assert result.frames_kept == 0
        assert os.path.getsize(os.path.join(directory, "window.log")) == 0

        assert snapshot.used(key, 1000, 1) == 200
        for _ in range(10):
            storage.acquire_entry(key, 1000, 1)
        result2 = storage.compact()
        assert result2.frames_kept == 10
        snapshot.close()
        storage.close()


class TestMaintenanceAndFacade:
    def test_fixed_window_counter_methods(self, directory):
        storage = FileStorage(directory, fsync=False)
        assert storage.check() is True
        assert storage.incr("fixed/key", 60) == 1
        assert storage.incr("fixed/key", 60, amount=10) == 11
        assert storage.get("fixed/key") == 11
        assert storage.get_expiry("fixed/key") > time.time() - 5
        storage.clear("fixed/key")
        assert storage.get("fixed/key") == 0
        assert storage.reset() == 0
        storage.close()

    def test_reset_clears_moving_history(self, directory):
        storage = FileStorage(directory, fsync=False)
        for i in range(5):
            storage.acquire_entry(f"reset/{i}/10/60", 10, 60)
        assert storage.reset() == 5
        assert storage.get_moving_window("reset/0/10/60", 10, 60)[1] == 0
        storage.close()

        reopened = FileStorage(directory, fsync=False)
        assert reopened.get_moving_window("reset/0/10/60", 10, 60)[1] == 0
        reopened.close()

    def test_rule_bound_facade(self, directory):
        quota = PersistentMovingWindow(directory, limit=10, window_seconds=1)
        assert quota.allow("station-1") is True
        assert quota.allow("station-1") is True
        assert quota.remaining("station-1") == 8
        snapshot = quota.snapshot()
        assert snapshot.remaining("station-1") == 8
        quota.allow("station-1")
        assert snapshot.remaining("station-1") == 8  # pinned
        snapshot.close()
        assert quota.remaining("station-1") == 7
        result = quota.compact()
        assert result is not None
        quota.close()

    def test_context_manager(self, directory):
        with FileStorage(directory, fsync=False) as storage:
            assert storage.acquire_entry("cm/key/1/60", 1, 60)
        # lock fd released; reopening works
        with FileStorage(directory, fsync=False) as storage:
            assert storage.get_moving_window("cm/key/1/60", 1, 60)[1] == 1


if __name__ == "__main__":
    raise SystemExit(pytest.main([__file__, "-v", "-o", "addopts="]))
