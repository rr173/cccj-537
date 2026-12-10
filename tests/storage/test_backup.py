"""
Tests for the crash-safe backup / restore interface
(:mod:`limits.storage.backup`) on top of the local persistent backend.

Coverage:

* multiple recovery points of one source on one medium, each restored into an
  empty directory with ordinary deductions, two-level reservations and
  settlements continuing normally;
* restored points keep original window timestamps, reservation deadlines and
  durable request-id verdicts, including for requests whose usage was already
  reclaimed;
* every point captures one complete committed state under concurrent
  multi-process deductions, reservations, settlements and compaction;
* torn source tails and interrupted point writes are never treated as
  committed, completed points stay independently restorable and new points
  can still be created afterwards;
* repeated backups are incremental through content-addressed chunk sharing.
"""

from __future__ import annotations

import json
import multiprocessing
import os
from pathlib import Path

import pytest

from limits.storage import (
    BackupError,
    FileStorage,
    IncompleteRecoveryPointError,
    QuotaRule,
    RecoveryPointNotFoundError,
    ReservationConflict,
    ReservationError,
    ReservationQuota,
    RestoreTargetError,
    backup_storage,
    cleanup_incomplete_points,
    delete_recovery_point,
    inspect_recovery_point,
    list_recovery_points,
    restore_backup,
)
from limits.storage.backup import CHUNK_SIZE
from limits.storage.file import (
    _TYPE_SETTLE,
    LEDGER_NAME,
    LOG_NAME,
    scan_frames,
    scan_ledger_frames,
)


class FakeClock:
    """Deterministic epoch clock shared by fork-spawned worker processes."""

    def __init__(self, start: float = 1_800_000_000.0) -> None:
        self.t = start

    def __call__(self) -> float:
        return self.t

    def advance(self, seconds: float) -> None:
        self.t += seconds


# A module-level clock so forked worker processes inherit one time base.
_GLOBAL_CLOCK = FakeClock()


@pytest.fixture
def source_dir(tmp_path):
    return str(tmp_path / "source-quota")


@pytest.fixture
def media_dir(tmp_path):
    return str(tmp_path / "media")


def _open(directory: str, *, fsync: bool = False) -> FileStorage:
    return FileStorage(directory, clock=_GLOBAL_CLOCK, fsync=fsync)


def _media_bytes(media_directory: str) -> int:
    total = 0
    for root, _dirs, files in os.walk(media_directory):
        for name in files:
            total += os.path.getsize(os.path.join(root, name))
    return total


def _station(limit: int = 100, window: float = 60.0) -> QuotaRule:
    return QuotaRule("STATION", "site-1", limit=limit, window_seconds=window)


def _device(limit: int = 30, window: float = 10.0) -> QuotaRule:
    return QuotaRule("DEVICE", "probe-7", limit=limit, window_seconds=window)


# ---------------------------------------------------------------------------
# Basic backup / restore mechanics
# ---------------------------------------------------------------------------


class TestBackupRestoreBasics:
    def test_restore_rebuilds_empty_directory_and_continues_business(
        self, source_dir, media_dir, tmp_path
    ):
        storage = _open(source_dir)
        station, device = _station(), _device()
        quota = ReservationQuota(storage=storage)
        outcome = quota.reserve("req-1", station, device, amount=6, ttl_seconds=8)
        assert outcome.accepted
        assert quota.settle("req-1", actual=2).applied
        for _ in range(10):
            assert quota.deduct(station)

        result = backup_storage(storage, media_dir, "point-1", fsync=False)
        assert result.point_name == "point-1"
        assert os.path.isfile(result.manifest_path)
        assert result.media_bytes_total == _media_bytes(media_dir)
        storage.close()

        target = str(tmp_path / "standby")
        restored = restore_backup(
            media_dir, "point-1", target, storage_options={"clock": _GLOBAL_CLOCK}
        )
        # The target holds exactly the three business data files plus lock.
        names = set(os.listdir(target))
        assert {LOG_NAME, LEDGER_NAME, "state.json", "lock"} <= names
        standby = ReservationQuota(storage=restored.storage)

        # Retry replays the original verdict without touching quotas.
        replay = standby.reserve("req-1", station, device, amount=6, ttl_seconds=8)
        assert replay.accepted and replay.replayed
        settle_replay = standby.settle("req-1", actual=2)
        assert settle_replay.replayed and settle_replay.status == "applied"

        # Station window: 2 settled units + 10 ordinary deductions = 12 used.
        assert standby.used(station) == 12
        assert standby.remaining(station) == 88
        assert standby.remaining(device) == 28

        # Ordinary business continues on the standby.
        assert standby.deduct(station)
        assert standby.deduct(device)
        new_reserve = standby.reserve("req-2", station, device, amount=4, ttl_seconds=4)
        assert new_reserve.accepted and not new_reserve.replayed
        assert standby.settle("req-2", actual=4).applied
        restored.storage.close()

    def test_restore_verifies_blob_checksums(self, source_dir, media_dir, tmp_path):
        storage = _open(source_dir)
        storage.acquire_entry("some/key/10/60", 10, 60)
        backup_storage(storage, media_dir, "p", fsync=False)
        storage.close()

        # Corrupt one stored blob.
        blob_root = os.path.join(media_dir, "blobs")
        blob_files = []
        for root, _dirs, files in os.walk(blob_root):
            blob_files.extend(os.path.join(root, f) for f in files)
        assert blob_files
        with open(blob_files[0], "r+b") as handle:
            handle.seek(0)
            handle.write(b"\x00" * min(16, os.path.getsize(blob_files[0])))

        with pytest.raises(BackupError, match="checksum"):
            restore_backup(media_dir, "p", str(tmp_path / "standby"))
        # The failed restore left no business files behind.
        target = tmp_path / "standby"
        assert not target.exists() or all(
            not f.endswith(".log") and not f.endswith(".json")
            for f in os.listdir(target)
        )

    def test_restore_reports_missing_blob(self, source_dir, media_dir, tmp_path):
        storage = _open(source_dir)
        storage.acquire_entry("some/key/10/60", 10, 60)
        backup_storage(storage, media_dir, "p", fsync=False)
        storage.close()

        blob_root = os.path.join(media_dir, "blobs")
        blob_files = []
        for root, _dirs, files in os.walk(blob_root):
            blob_files.extend(os.path.join(root, f) for f in files)
        assert blob_files
        os.unlink(blob_files[0])

        with pytest.raises(BackupError, match="missing blob"):
            restore_backup(media_dir, "p", str(tmp_path / "standby"))
        # No half-written business file survives the failed restore.
        target = tmp_path / "standby"
        if target.exists():
            assert not any(
                f in {LOG_NAME, LEDGER_NAME, "state.json"} for f in os.listdir(target)
            )

    def test_restore_requires_empty_or_new_target(
        self, source_dir, media_dir, tmp_path
    ):
        storage = _open(source_dir)
        storage.acquire_entry("k/1/60", 1, 60)
        backup_storage(storage, media_dir, "p", fsync=False)
        storage.close()

        occupied = tmp_path / "occupied"
        occupied.mkdir()
        (occupied / "window.log").write_bytes(b"anything")
        with pytest.raises(RestoreTargetError):
            restore_backup(media_dir, "p", str(occupied))

        file_target = tmp_path / "a-file"
        file_target.write_bytes(b"x")
        with pytest.raises(RestoreTargetError):
            restore_backup(media_dir, "p", str(file_target))

        # An existing but empty directory is accepted.
        empty = tmp_path / "empty"
        empty.mkdir()
        result = restore_backup(media_dir, "p", str(empty))
        result.storage.close()

    def test_unknown_and_invalid_point_names(self, source_dir, media_dir):
        storage = _open(source_dir)
        storage.acquire_entry("k/1/60", 1, 60)
        with pytest.raises(RecoveryPointNotFoundError):
            inspect_recovery_point(media_dir, "missing")
        with pytest.raises(RecoveryPointNotFoundError):
            restore_backup(media_dir, "missing", str(Path(media_dir) / "t"))
        for bad in ("", "a/b", "..", "."):
            with pytest.raises(ValueError):
                backup_storage(storage, media_dir, bad, fsync=False)
        storage.close()

    def test_duplicate_point_needs_replace(self, source_dir, media_dir):
        storage = _open(source_dir)
        storage.acquire_entry("k/10/60", 10, 60)
        backup_storage(storage, media_dir, "p", fsync=False)
        storage.acquire_entry("k/10/60", 10, 60)
        with pytest.raises(BackupError):
            backup_storage(storage, media_dir, "p", fsync=False)
        result = backup_storage(storage, media_dir, "p", fsync=False, replace=True)
        assert result.point_name == "p"
        storage.close()

    def test_listing_and_catalogue(self, source_dir, media_dir):
        storage = _open(source_dir)
        storage.acquire_entry("k/10/60", 10, 60)
        backup_storage(storage, media_dir, "p1", fsync=False)
        storage.acquire_entry("k/10/60", 10, 60)
        backup_storage(storage, media_dir, "p2", fsync=False)
        storage.close()

        points = list_recovery_points(media_dir)
        assert [p.name for p in points] == ["p1", "p2"]
        assert all(p.complete for p in points)
        with open(os.path.join(media_dir, "index.json"), encoding="utf-8") as handle:
            index = json.load(handle)
        assert set(index["points"]) == {"p1", "p2"}

        # A deleted index is rebuilt from the authoritative point directories.
        os.unlink(os.path.join(media_dir, "index.json"))
        points = list_recovery_points(media_dir)
        assert [p.name for p in points] == ["p1", "p2"]
        assert os.path.isfile(os.path.join(media_dir, "index.json"))

    def test_delete_point_keeps_other_points_restorable(
        self, source_dir, media_dir, tmp_path
    ):
        storage = _open(source_dir)
        storage.acquire_entry("k/10/60", 10, 60)
        backup_storage(storage, media_dir, "p1", fsync=False)
        storage.acquire_entry("k/10/60", 10, 60)
        backup_storage(storage, media_dir, "p2", fsync=False)
        storage.close()

        delete_recovery_point(media_dir, "p1")
        with pytest.raises(RecoveryPointNotFoundError):
            inspect_recovery_point(media_dir, "p1")
        result = restore_backup(
            media_dir,
            "p2",
            str(tmp_path / "standby"),
            storage_options={"clock": _GLOBAL_CLOCK},
        )
        assert result.storage.get_moving_window("k/10/60", 10, 60)[1] == 2
        result.storage.close()

    def test_empty_source_backs_up_and_restores(self, source_dir, media_dir, tmp_path):
        storage = _open(source_dir)
        result = backup_storage(storage, media_dir, "empty", fsync=True)
        assert result.chunks_written == 0
        storage.close()

        target = str(tmp_path / "standby")
        restored = restore_backup(
            media_dir, "empty", target, storage_options={"clock": _GLOBAL_CLOCK}
        )
        standby = ReservationQuota(storage=restored.storage)
        station, device = _station(), _device()
        # A fresh, fully usable business directory.
        assert standby.remaining(station) == station.limit
        assert standby.deduct(station)
        reserve = standby.reserve("first", station, device, amount=2, ttl_seconds=4)
        assert reserve.accepted and not reserve.replayed
        assert standby.settle("first", actual=1).applied
        restored.storage.close()

    def test_fsync_backup_is_durable_and_reopenable(
        self, source_dir, media_dir, tmp_path
    ):
        storage = FileStorage(source_dir, fsync=True)
        storage.acquire_entry("durable/key/10/60", 10, 60)
        result = backup_storage(storage, media_dir, "p", fsync=True)
        storage.close()

        # Reopen the medium read-only-ish: a second storage process can list
        # and restore the point without any leftover staging files.
        points = list_recovery_points(media_dir)
        assert len(points) == 1 and points[0].complete
        for root, _dirs, files in os.walk(media_dir):
            assert not any(name.endswith(".tmp") for name in files)
        restored = restore_backup(media_dir, "p", str(tmp_path / "standby"))
        assert restored.storage.get_moving_window("durable/key/10/60", 10, 60)[1] == 1
        restored.storage.close()
        assert os.path.isfile(result.manifest_path)


# ---------------------------------------------------------------------------
# Multiple points, older restorable after newer, timestamps and deadlines
# ---------------------------------------------------------------------------


class TestRecoveryPointSemantics:
    def test_older_point_restorable_after_newer_point(
        self, source_dir, media_dir, tmp_path
    ):
        storage = _open(source_dir)
        key = "COLLECT/station/100/60/second"
        for _ in range(10):
            storage.acquire_entry(key, 100, 60)
        backup_storage(storage, media_dir, "rp1", fsync=False)
        for _ in range(20):
            storage.acquire_entry(key, 100, 60)
        backup_storage(storage, media_dir, "rp2", fsync=False)
        storage.close()

        first = restore_backup(
            media_dir,
            "rp1",
            str(tmp_path / "first"),
            storage_options={"clock": _GLOBAL_CLOCK},
        )
        assert first.storage.get_moving_window(key, 100, 60)[1] == 10
        first.storage.close()

        second = restore_backup(
            media_dir,
            "rp2",
            str(tmp_path / "second"),
            storage_options={"clock": _GLOBAL_CLOCK},
        )
        assert second.storage.get_moving_window(key, 100, 60)[1] == 30
        second.storage.close()

        # Restoring the older point again after the newer one still works.
        again = restore_backup(
            media_dir,
            "rp1",
            str(tmp_path / "first-again"),
            storage_options={"clock": _GLOBAL_CLOCK},
        )
        assert again.storage.get_moving_window(key, 100, 60)[1] == 10
        again.storage.close()

    def test_original_window_timestamps_survive_restore(
        self, source_dir, media_dir, tmp_path
    ):
        storage = _open(source_dir)
        key = "COLLECT/clock/10/60/second"
        stamp = _GLOBAL_CLOCK.t
        assert storage.acquire_entry(key, 10, 60)
        backup_storage(storage, media_dir, "p", fsync=False)
        storage.close()

        _GLOBAL_CLOCK.advance(30.0)
        result = restore_backup(
            media_dir,
            "p",
            str(tmp_path / "standby"),
            storage_options={"clock": _GLOBAL_CLOCK},
        )
        start, count = result.storage.get_moving_window(key, 10, 60)
        assert count == 1
        assert start == stamp  # original timestamp => original expiry
        _GLOBAL_CLOCK.advance(31.0)  # past the 60s window from the stamp
        assert result.storage.get_moving_window(key, 10, 60)[1] == 0
        assert result.storage.acquire_entry(key, 10, 60)
        result.storage.close()
        _GLOBAL_CLOCK.__init__(1_800_000_000.0)

    def test_pending_reservation_keeps_original_deadline(
        self, source_dir, media_dir, tmp_path
    ):
        storage = _open(source_dir)
        station, device = _station(), _device()
        quota = ReservationQuota(storage=storage)
        reserve_at = _GLOBAL_CLOCK.t
        outcome = quota.reserve("hold-1", station, device, amount=5, ttl_seconds=8)
        assert outcome.accepted
        assert outcome.deadline == reserve_at + 8.0
        backup_storage(storage, media_dir, "p", fsync=False)
        storage.close()

        _GLOBAL_CLOCK.advance(3.0)
        result = restore_backup(
            media_dir,
            "p",
            str(tmp_path / "standby"),
            storage_options={"clock": _GLOBAL_CLOCK},
        )
        standby = ReservationQuota(storage=result.storage)
        # The hold is still active with its original deadline (5s left).
        assert standby.remaining(station) == 95
        assert standby.remaining(device) == 25
        _GLOBAL_CLOCK.advance(5.1)  # now > original deadline
        assert standby.remaining(station) == 100
        assert standby.remaining(device) == 30
        late = standby.settle("hold-1", actual=1)
        assert late.expired and not late.replayed
        # The expired verdict is durable on the standby.
        assert standby.settle("hold-1", actual=1).expired
        result.storage.close()
        _GLOBAL_CLOCK.__init__(1_800_000_000.0)

    def test_rejected_and_reclaimed_request_verdicts_still_replay(
        self, source_dir, media_dir, tmp_path
    ):
        storage = _open(source_dir)
        station, device = _station(10, 10.0), _device(10, 10.0)
        quota = ReservationQuota(storage=storage)
        accepted = quota.reserve("ok", station, device, amount=9, ttl_seconds=5)
        assert accepted.accepted
        assert quota.settle("ok", actual=9).applied
        rejected = quota.reserve("no-room", station, device, amount=5, ttl_seconds=5)
        assert not rejected.accepted
        backup_storage(storage, media_dir, "before-reclaim", fsync=False)

        # Let every window event expire and reclaim the window log. The ledger
        # is retained, so verdicts must still replay afterwards.
        _GLOBAL_CLOCK.advance(12.0)
        storage.compact()
        assert os.path.getsize(os.path.join(source_dir, LOG_NAME)) == 0
        backup_storage(storage, media_dir, "after-reclaim", fsync=False)
        storage.close()

        result = restore_backup(
            media_dir,
            "after-reclaim",
            str(tmp_path / "standby"),
            storage_options={"clock": _GLOBAL_CLOCK},
        )
        standby = ReservationQuota(storage=result.storage)
        replay_ok = standby.reserve("ok", station, device, amount=9, ttl_seconds=5)
        assert replay_ok.accepted and replay_ok.replayed
        assert standby.settle("ok", actual=9).replayed
        replay_bad = standby.reserve(
            "no-room", station, device, amount=5, ttl_seconds=5
        )
        assert not replay_bad.accepted and replay_bad.replayed
        with pytest.raises(ReservationError):
            standby.settle("no-room", actual=1)
        result.storage.close()
        _GLOBAL_CLOCK.__init__(1_800_000_000.0)

    def test_conflicting_retry_still_raises_after_restore(
        self, source_dir, media_dir, tmp_path
    ):
        storage = _open(source_dir)
        station, device = _station(), _device()
        quota = ReservationQuota(storage=storage)
        assert quota.reserve("c", station, device, amount=4, ttl_seconds=4).accepted
        backup_storage(storage, media_dir, "p", fsync=False)
        storage.close()

        result = restore_backup(
            media_dir,
            "p",
            str(tmp_path / "standby"),
            storage_options={"clock": _GLOBAL_CLOCK},
        )
        standby = ReservationQuota(storage=result.storage)
        other_device = QuotaRule("DEVICE", "probe-8", limit=30, window_seconds=10.0)
        with pytest.raises(ReservationConflict):
            standby.reserve("c", station, other_device, amount=4, ttl_seconds=4)
        assert standby.settle("c", actual=4).applied
        with pytest.raises(ReservationConflict):
            standby.settle("c", actual=3)
        result.storage.close()


# ---------------------------------------------------------------------------
# Crash safety
# ---------------------------------------------------------------------------


class TestCrashSafety:
    def test_torn_source_tail_is_excluded_from_backup(
        self, source_dir, media_dir, tmp_path
    ):
        storage = _open(source_dir)
        key = "torn/acc/100/60"
        for _ in range(4):
            assert storage.acquire_entry(key, 100, 60)
        storage.close()

        log_path = os.path.join(source_dir, LOG_NAME)
        raw = Path(log_path).read_bytes()
        with open(log_path, "r+b") as handle:
            handle.truncate(len(raw) - 11)  # partial last frame
        # Same for the ledger: reserve, then append a malformed partial frame.
        ledger_path = os.path.join(source_dir, LEDGER_NAME)
        reopened = _open(source_dir)
        station, device = _station(), _device()
        quota = ReservationQuota(storage=reopened)
        assert quota.reserve("r1", station, device, amount=2, ttl_seconds=4).accepted
        reopened.close()
        with open(ledger_path, "ab") as handle:
            handle.write(b"\x05\x00\x00\x00" + b"\xde\xad\xbe\xef" * 4)

        recovered = _open(source_dir)
        # The partial window frame is already discarded: only 3 committed hits.
        assert recovered.get_moving_window(key, 100, 60)[1] == 3
        # The backup must only see fully committed updates; the torn ledger
        # append must not appear, but the committed reserve stays replayable.
        backup_storage(recovered, media_dir, "p", fsync=False)
        manifest = inspect_recovery_point(media_dir, "p")
        recovered.close()

        restored = restore_backup(
            media_dir,
            "p",
            str(tmp_path / "standby"),
            storage_options={"clock": _GLOBAL_CLOCK},
        )
        assert restored.storage.get_moving_window(key, 100, 60)[1] == 3
        standby = ReservationQuota(storage=restored.storage)
        replay = standby.reserve("r1", station, device, amount=2, ttl_seconds=4)
        assert replay.accepted and replay.replayed
        restored.storage.close()

        # The captured window log has no torn tail.
        assert manifest["files"][LOG_NAME]["size"] <= len(raw) - 11

    def test_interrupted_point_does_not_damage_completed_points(
        self, source_dir, media_dir, tmp_path
    ):
        storage = _open(source_dir)
        storage.acquire_entry("k/10/60", 10, 60)
        backup_storage(storage, media_dir, "good", fsync=False)

        # Simulate a power loss while writing a second point: the point
        # directory exists with partial blobs but no manifest.
        interrupted = os.path.join(media_dir, "points", "interrupted")
        os.makedirs(interrupted)
        with open(os.path.join(interrupted, "staging.tmp"), "wb") as handle:
            handle.write(b"partial")
        os.makedirs(os.path.join(media_dir, "blobs", "ff"), exist_ok=True)
        with open(os.path.join(media_dir, "blobs", "ff", "ghost"), "wb") as handle:
            handle.write(b"x" * 100)

        points = list_recovery_points(media_dir)
        by_name = {p.name: p for p in points}
        assert by_name["good"].complete
        assert not by_name["interrupted"].complete

        with pytest.raises(IncompleteRecoveryPointError):
            inspect_recovery_point(media_dir, "interrupted")
        with pytest.raises(IncompleteRecoveryPointError):
            restore_backup(media_dir, "interrupted", str(tmp_path / "never"))

        # The completed point remains independently restorable.
        good = restore_backup(
            media_dir,
            "good",
            str(tmp_path / "good-standby"),
            storage_options={"clock": _GLOBAL_CLOCK},
        )
        assert good.storage.get_moving_window("k/10/60", 10, 60)[1] == 1
        good.storage.close()

        # Cleanup reports the bad point and new backups work again.
        removed = cleanup_incomplete_points(media_dir)
        assert removed == ("interrupted",)
        storage.acquire_entry("k/10/60", 10, 60)
        new_result = backup_storage(storage, media_dir, "new-point", fsync=False)
        assert os.path.isfile(new_result.manifest_path)
        restored = restore_backup(
            media_dir,
            "new-point",
            str(tmp_path / "new-standby"),
            storage_options={"clock": _GLOBAL_CLOCK},
        )
        assert restored.storage.get_moving_window("k/10/60", 10, 60)[1] == 2
        restored.storage.close()
        storage.close()

    def test_reusing_interrupted_point_name_overwrites_leftovers(
        self, source_dir, media_dir
    ):
        storage = _open(source_dir)
        storage.acquire_entry("k/10/60", 10, 60)
        interrupted = os.path.join(media_dir, "points", "p")
        os.makedirs(interrupted)
        with open(os.path.join(interrupted, "staging.tmp"), "wb") as handle:
            handle.write(b"partial")

        result = backup_storage(storage, media_dir, "p", fsync=False)
        assert result.incomplete_points == ("p",)
        assert inspect_recovery_point(media_dir, "p")["point"] == "p"
        storage.close()

    def test_backup_after_source_power_loss_can_still_create_points(
        self, source_dir, media_dir, tmp_path
    ):
        storage = _open(source_dir)
        key = "power/acc/10/60"
        for _ in range(3):
            storage.acquire_entry(key, 10, 60)
        storage.close()
        raw = Path(os.path.join(source_dir, LOG_NAME)).read_bytes()
        with open(os.path.join(source_dir, LOG_NAME), "r+b") as handle:
            handle.truncate(len(raw) - 7)

        recovered = _open(source_dir)
        backup_storage(recovered, media_dir, "p1", fsync=False)
        assert recovered.acquire_entry(key, 10, 60)
        backup_storage(recovered, media_dir, "p2", fsync=False)
        recovered.close()

        restored = restore_backup(
            media_dir,
            "p2",
            str(tmp_path / "standby"),
            storage_options={"clock": _GLOBAL_CLOCK},
        )
        assert restored.storage.get_moving_window(key, 10, 60)[1] == 3
        restored.storage.close()


# ---------------------------------------------------------------------------
# Incremental size accounting
# ---------------------------------------------------------------------------


class TestIncrementalBackups:
    def test_second_point_reuses_chunks(self, source_dir, media_dir):
        storage = _open(source_dir)
        key = "inc/acc/1000/60"
        for _ in range(2000):
            storage.acquire_entry(key, 1000, 60)
        first = backup_storage(storage, media_dir, "p1", fsync=False)
        size_after_first = _media_bytes(media_dir)
        assert first.chunks_reused == 0

        for _ in range(50):
            storage.acquire_entry(key, 1000, 60)
        second = backup_storage(storage, media_dir, "p2", fsync=False)
        size_after_second = _media_bytes(media_dir)

        # Only the tail chunks of the appended log can be new; the bulk of the
        # first point's chunks are reused byte-for-byte.
        log_size = os.path.getsize(os.path.join(source_dir, LOG_NAME))
        expected_new_chunks = (
            log_size + CHUNK_SIZE - 1
        ) // CHUNK_SIZE - first.chunks_written
        assert second.chunks_written <= expected_new_chunks + 1
        assert second.chunks_reused >= first.chunks_written - 1
        assert size_after_second - size_after_first <= 2 * CHUNK_SIZE + 8 * 1024
        storage.close()

    def test_second_point_increment_under_128_kib(self, source_dir, media_dir):
        # Mirrors the acceptance scale: thousands of ledger-backed requests
        # make the first point multi-megabyte; the second point must add only
        # the tail chunks of the small inter-backup workload plus its manifest.
        storage = _open(source_dir)
        station, device = (
            _station(1_000_000, 60.0),
            QuotaRule("DEVICE", "probe", limit=1_000_000, window_seconds=10.0),
        )
        quota = ReservationQuota(storage=storage)
        for index in range(1200):
            request_id = f"{index:064x}"
            assert quota.reserve(
                request_id, station, device, amount=1, ttl_seconds=9
            ).accepted
            assert quota.settle(request_id, actual=1).applied
        backup_storage(storage, media_dir, "rp1", fsync=False)
        size_one = _media_bytes(media_dir)

        # A small inter-backup workload: ordinary deductions + reserves.
        for _ in range(24):
            storage.acquire_entry(station.key, 1_000_000, 60)
        for index in range(8):
            request_id = f"new-{index:064x}"
            assert quota.reserve(
                request_id, station, device, amount=2, ttl_seconds=5
            ).accepted
            assert quota.settle(request_id, actual=1).applied
        second = backup_storage(storage, media_dir, "rp2", fsync=False)
        size_two = _media_bytes(media_dir)
        storage.close()

        increment = size_two - size_one
        assert increment <= 128 * 1024
        # Manifest + index plus at most the touched tail chunks.
        assert second.chunks_written <= 4

    def test_compaction_does_not_break_older_points(
        self, source_dir, media_dir, tmp_path
    ):
        storage = _open(source_dir)
        key = "compact/acc/10/10"
        for _ in range(5):
            storage.acquire_entry(key, 10, 10)
        # Capture while the five events are still inside their window.
        backup_storage(storage, media_dir, "before", fsync=False)
        _GLOBAL_CLOCK.advance(11.0)
        storage.compact()
        for _ in range(2):
            storage.acquire_entry(key, 10, 10)
        backup_storage(storage, media_dir, "after", fsync=False)
        storage.close()

        # Querying the old point at its pinned era still shows the five units.
        before = restore_backup(
            media_dir,
            "before",
            str(tmp_path / "before"),
            storage_options={"clock": FakeClock(1_800_000_000.0)},
        )
        assert before.storage.get_moving_window(key, 10, 10)[1] == 5
        before.storage.close()
        after = restore_backup(
            media_dir,
            "after",
            str(tmp_path / "after"),
            storage_options={"clock": _GLOBAL_CLOCK},
        )
        assert after.storage.get_moving_window(key, 10, 10)[1] == 2
        after.storage.close()
        _GLOBAL_CLOCK.__init__(1_800_000_000.0)


# ---------------------------------------------------------------------------
# Concurrent multi-process consistency
# ---------------------------------------------------------------------------


def _worker_activity(
    directory: str,
    worker_id: int,
    rounds: int,
    compact: bool,
) -> None:
    storage = FileStorage(directory, clock=_GLOBAL_CLOCK, fsync=False)
    station = QuotaRule("STATION", "site-1", limit=100000, window_seconds=60.0)
    device = QuotaRule(
        "DEVICE", f"probe-{worker_id}", limit=100000, window_seconds=10.0
    )
    quota = ReservationQuota(storage=storage)
    try:
        for round_index in range(rounds):
            request_id = f"w{worker_id}-r{round_index}"
            reserve = quota.reserve(
                request_id, station, device, amount=3, ttl_seconds=8
            )
            if reserve.accepted:
                quota.settle(request_id, actual=(round_index % 3) + 1)
            quota.deduct(station)
            quota.deduct(device)
        if compact:
            storage.compact()
    finally:
        storage.close()


def _worker_backup(directory: str, media: str, point_name: str) -> None:
    storage = FileStorage(directory, clock=_GLOBAL_CLOCK, fsync=False)
    try:
        backup_storage(storage, media, point_name, fsync=False)
    finally:
        storage.close()


class TestConcurrentBackup:
    def test_point_never_splits_a_settlement_across_the_cut(
        self, source_dir, media_dir, tmp_path
    ):
        # A settle is one ledger append touching both quota lines. Every
        # captured point must show the settle's whole verdict or none of it,
        # and the ledger must remain internally pairable on restore.
        storage = _open(source_dir)
        station, device = (
            _station(1000, 60.0),
            QuotaRule("DEVICE", "probe", limit=1000, window_seconds=10.0),
        )
        quota = ReservationQuota(storage=storage)
        for index in range(30):
            assert quota.reserve(
                f"req-{index}", station, device, amount=4, ttl_seconds=9
            ).accepted
        # Interleave points between the settles.
        settle_round = 0
        for index in range(30):
            outcome = quota.settle(f"req-{index}", actual=(index % 4))
            assert outcome.applied
            if index % 5 == 4:
                settle_round += 1
                backup_storage(storage, media_dir, f"cut-{settle_round}", fsync=False)
        backup_storage(storage, media_dir, "cut-final", fsync=False)
        storage.close()

        for point in [f"cut-{i}" for i in range(1, settle_round + 1)] + ["cut-final"]:
            target = str(tmp_path / point)
            result = restore_backup(
                media_dir,
                point,
                target,
                storage_options={"clock": _GLOBAL_CLOCK},
            )
            ledger_raw = Path(target, LEDGER_NAME).read_bytes()
            frames, valid_end = scan_ledger_frames(ledger_raw)
            assert valid_end == len(ledger_raw)

            reserves: dict[str, int] = {}
            settles: dict[str, int] = {}
            for frame in frames:
                if frame.ftype in (2, 4):
                    reserves[frame.request_id] = frame.ftype
                elif frame.ftype == _TYPE_SETTLE:
                    settles[frame.request_id] = frame.settle_flag

            # Every settle frame at this point has its preceding reserve frame.
            assert set(settles) <= set(reserves)
            # No rejected reserve can carry a settle.
            assert all(reserves[rid] == 2 for rid in settles)

            # Replay each settled request: the stored verdict comes back.
            standby = ReservationQuota(storage=result.storage)
            for request_id in sorted(settles):
                record = result.storage._reservations[request_id]
                replay = standby.settle(request_id, actual=int(record.actual or 0))
                assert replay.replayed
            result.storage.close()

    def test_each_point_is_one_committed_state(self, source_dir, media_dir, tmp_path):
        storage = _open(source_dir)
        station = _station(100000, 60.0)
        # Seed some history.
        for _ in range(50):
            storage.acquire_entry(station.key, 100000, 60)
        storage.close()

        workers = [
            multiprocessing.Process(
                target=_worker_activity,
                args=(source_dir, worker_id, 40, worker_id == 0),
            )
            for worker_id in range(4)
        ]
        backup_proc = multiprocessing.Process(
            target=_worker_backup, args=(source_dir, media_dir, "mid")
        )
        for worker in workers:
            worker.start()
        backup_proc.start()
        for worker in workers:
            worker.join(timeout=120)
            assert worker.exitcode == 0
        backup_proc.join(timeout=120)
        assert backup_proc.exitcode == 0

        # A final point after every writer has quiesced.
        storage = _open(source_dir)
        backup_storage(storage, media_dir, "end", fsync=False)

        for point_name in ("mid", "end"):
            # Raises if the point is incomplete.
            inspect_recovery_point(media_dir, point_name)
            target = str(tmp_path / f"standby-{point_name}")
            result = restore_backup(
                media_dir,
                point_name,
                target,
                storage_options={"clock": _GLOBAL_CLOCK},
            )

            # Every captured log is a complete, scan-valid committed prefix.
            window_bytes = Path(target, LOG_NAME).read_bytes()
            ledger_bytes = Path(target, LEDGER_NAME).read_bytes()
            _wframes, w_end = scan_frames(window_bytes)
            _lframes, l_end = scan_ledger_frames(ledger_bytes)
            assert w_end == len(window_bytes)
            assert l_end == len(ledger_bytes)

            # Ledger replay must not raise and reserves/settles stay paired:
            # retrying every recorded request id returns the stored verdict.
            standby_store = result.storage
            quota = ReservationQuota(storage=standby_store)
            ledger_frames, _ = scan_ledger_frames(ledger_bytes)
            reserve_ids = {
                frame.request_id for frame in ledger_frames if frame.request_id
            }
            # The settle frames actually committed at this point.
            settled_ids = {
                frame.request_id
                for frame in ledger_frames
                if frame.ftype == _TYPE_SETTLE and frame.request_id
            }
            replayed_reserves = replayed_settles = 0
            for request_id in sorted(reserve_ids):
                record = standby_store._reservations[request_id]
                outcome = quota.reserve(
                    request_id,
                    QuotaRule(
                        "STATION",
                        "site-1",
                        limit=record.station_limit,
                        window_seconds=record.station_window,
                    ),
                    QuotaRule(
                        "DEVICE",
                        record.device_key.split("/")[1],
                        limit=record.device_limit,
                        window_seconds=record.device_window,
                    ),
                    amount=record.amount,
                    ttl_seconds=record.ttl,
                )
                assert outcome.replayed
                replayed_reserves += 1
                if outcome.accepted and request_id in settled_ids:
                    # A settle committed at the point must replay its verdict.
                    assert record.state == record.SETTLED
                    settle = quota.settle(request_id, actual=int(record.actual or 0))
                    assert settle.replayed
                    replayed_settles += 1
            assert replayed_reserves == len(reserve_ids)
            assert replayed_settles == len(settled_ids)
            standby_store.close()

        storage.close()


if __name__ == "__main__":
    raise SystemExit(pytest.main([__file__, "-v", "-o", "addopts="]))
