"""
Crash-safe backup and restore for the local persistent moving-window backend.

A *recovery point* is one complete committed state of a
:class:`~limits.storage.file.FileStorage` business directory, copied onto an
independent medium (another disk, a mounted removable volume, ...) from which
a standby machine can rebuild an *empty* business directory and immediately
serve ordinary deductions, two-level reservations and settlements with the
same semantics and timestamps as the source.

Media layout (everything lives inside the caller supplied media directory)::

    media.lock                  flock target serializing point creation
    index.json                  committed catalogue of recovery points
    points/<name>/manifest.json point descriptor; present == point committed
    blobs/ab/cdef...            content-addressed, immutable 32 KiB chunks,
                                shared by every point (deduplication makes
                                repeated backups incremental)

Design properties
-----------------

* **One linearization point per recovery point.** The capture runs inside the
  storage's normal ``RLock + flock`` transaction: every log is synchronized
  with other processes first, and exactly one committed prefix of each log
  (plus the matching ``state.json``) is copied. A settle can never be split
  across the cut, and a reservation whose verdict was committed is captured
  even when its hold has already been lazily released at its deadline,
  because the reservation ledger is never compacted away.
* **Torn source writes are never committed.** The capture scans both framed
  logs with the same length/CRC32 codec as normal recovery and stores only the
  valid prefix; a partial tail left by a power loss is ignored by every point.
* **Points are independently recoverable.** Blobs are content-addressed and
  never rewritten; each point owns its own directory and its manifest is
  published through an atomic rename *last*. Interrupting a point write leaves
  a directory without a manifest, which is reported as an unrecoverable
  (incomplete) point without affecting any previously completed point. After
  cleanup, new points can be created again.
* **Backups are incremental.** ``window.log`` and ``requests.log`` are split
  into fixed 32 KiB chunks; only chunks not already present on the medium are
  written, so a second point costs at most a few chunks of new log bytes plus
  its small manifest.
* **Restore needs only the medium.** :func:`restore_backup` verifies every
  blob checksum, reassembles the exact committed bytes into an empty target
  directory and returns an opened :class:`FileStorage`; the reservation ledger
  is restored verbatim, so request-id retries replay the original verdicts and
  open reservations keep their original deadlines.

All metadata uses UTF-8 JSON; every payload chunk is independently verified
with SHA-256.
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import tempfile
import time
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .file import (
    LEDGER_NAME,
    LOG_NAME,
    STATE_NAME,
    FileStorage,
    scan_frames,
    scan_ledger_frames,
)

__all__ = [
    "BACKUP_FORMAT_VERSION",
    "CHUNK_SIZE",
    "BackupError",
    "BackupInProgressError",
    "BackupResult",
    "IncompleteRecoveryPointError",
    "RecoveryPointInfo",
    "RecoveryPointNotFoundError",
    "RestoreResult",
    "RestoreTargetError",
    "UnknownBackupFormatError",
    "backup_storage",
    "cleanup_incomplete_points",
    "delete_recovery_point",
    "inspect_recovery_point",
    "list_recovery_points",
    "restore_backup",
]

#: On-medium format version stored in every manifest and the index.
BACKUP_FORMAT_VERSION = 1
#: Fixed chunk size for the content-addressed blob store. 32 KiB keeps the
#: new-bytes cost of a second recovery point in the low tens of KiB while a
#: manifest stays a compact JSON document.
CHUNK_SIZE = 32 * 1024

_INDEX_NAME = "index.json"
_INDEX_TMP_NAME = "index.json.tmp"
_LOCK_NAME = "media.lock"
_POINTS_DIRNAME = "points"
_BLOBS_DIRNAME = "blobs"
_MANIFEST_NAME = "manifest.json"
_MANIFEST_TMP_NAME = "manifest.json.tmp"
#: Files captured from a business directory. ``lock`` and ``*.tmp`` are
#: deliberately excluded: the standby creates its own lock, and stale temps
#: are transient crash artifacts.
_CAPTURED_FILES = (LOG_NAME, LEDGER_NAME, STATE_NAME)


# ---------------------------------------------------------------------------
# Errors
# ---------------------------------------------------------------------------


class BackupError(Exception):
    """Base class for every backup/restore failure."""


class RecoveryPointNotFoundError(BackupError):
    """The named recovery point does not exist on the medium."""


class IncompleteRecoveryPointError(BackupError):
    """A point directory exists but its manifest was never committed.

    The point cannot be restored. Previously completed points on the same
    medium remain intact. Call :func:`cleanup_incomplete_points` (or retry the
    same point name) to remove the leftovers.
    """


class BackupInProgressError(BackupError):
    """Another backup of the same point name is already running/crashed.

    A point directory without a manifest is either being written right now or
    belongs to an interrupted backup. Retry with the same name after cleanup,
    or choose another name.
    """


class RestoreTargetError(BackupError):
    """The restore target directory is missing, non-empty or not a directory."""


class UnknownBackupFormatError(BackupError):
    """A manifest or the index uses an unsupported format version."""


# ---------------------------------------------------------------------------
# Result objects
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class BackupResult:
    """Outcome of :func:`backup_storage`."""

    point_name: str
    media_directory: str
    source_directory: str
    created_at: float
    #: Total size of every regular file under the media directory afterwards.
    media_bytes_total: int
    #: Number of bytes added to the media directory by this backup.
    bytes_added: int
    #: Number of new content-addressed chunks written (existing chunks reused).
    chunks_written: int
    chunks_reused: int
    manifest_path: str
    #: Point directories left behind by interrupted earlier backups.
    incomplete_points: tuple[str, ...] = field(default_factory=tuple)


@dataclass(frozen=True)
class RestoreResult:
    """Outcome of :func:`restore_backup`."""

    point_name: str
    media_directory: str
    target_directory: str
    storage: FileStorage
    manifest: dict[str, Any]


@dataclass(frozen=True)
class RecoveryPointInfo:
    """One entry of :func:`list_recovery_points`."""

    name: str
    created_at: float
    source_directory: str
    complete: bool
    manifest_path: str | None


# ---------------------------------------------------------------------------
# Small filesystem helpers
# ---------------------------------------------------------------------------


def _fsync_directory(path: str) -> None:
    fd = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _write_all(fd: int, data: bytes) -> None:
    view = memoryview(data)
    while view:
        written = os.write(fd, view)
        if written <= 0:  # pragma: no cover - defensive
            raise OSError("short write")
        view = view[written:]


def _atomic_write_text(path: str, tmp_path: str, text: str, *, fsync: bool) -> None:
    fd = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
    try:
        _write_all(fd, text.encode("utf-8"))
        if fsync:
            os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp_path, path)
    if fsync:
        _fsync_directory(os.path.dirname(path) or ".")


def _directory_bytes(root: str) -> int:
    total = 0
    for dirpath, _dirnames, filenames in os.walk(root):
        for name in filenames:
            full = os.path.join(dirpath, name)
            try:
                total += os.path.getsize(full)
            except OSError:
                # A file may vanish between scan and stat (e.g. concurrent
                # cleanup); counting what remains is sufficient for callers
                # that only use the number for size accounting.
                continue
    return total


def _media_paths(media_directory: str | Path) -> dict[str, str]:
    base = os.path.abspath(os.fspath(media_directory))
    return {
        "base": base,
        "lock": os.path.join(base, _LOCK_NAME),
        "index": os.path.join(base, _INDEX_NAME),
        "index_tmp": os.path.join(base, _INDEX_TMP_NAME),
        "points": os.path.join(base, _POINTS_DIRNAME),
        "blobs": os.path.join(base, _BLOBS_DIRNAME),
    }


def _blob_path(blobs_dir: str, digest: str) -> str:
    return os.path.join(blobs_dir, digest[:2], digest[2:])


@contextmanager
def _media_lock(media_directory: str | Path) -> Iterator[None]:
    """Exclusive cross-process lock serializing point creation on a medium."""
    paths = _media_paths(media_directory)
    os.makedirs(paths["base"], exist_ok=True)
    lock_fd = os.open(paths["lock"], os.O_RDWR | os.O_CREAT, 0o644)
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX)
        yield
    finally:
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_UN)
        finally:
            os.close(lock_fd)


# ---------------------------------------------------------------------------
# Point discovery / index maintenance
# ---------------------------------------------------------------------------


def _read_json(path: str) -> dict[str, Any]:
    with open(path, "r", encoding="utf-8") as handle:
        data = json.load(handle)
    if not isinstance(data, dict):
        raise TypeError(f"{path} does not contain a JSON object")
    return data


def _scan_points(points_dir: str) -> list[RecoveryPointInfo]:
    if not os.path.isdir(points_dir):
        return []
    infos: list[RecoveryPointInfo] = []
    for name in sorted(os.listdir(points_dir)):
        point_dir = os.path.join(points_dir, name)
        if not os.path.isdir(point_dir):
            continue
        manifest_path = os.path.join(point_dir, _MANIFEST_NAME)
        if os.path.isfile(manifest_path):
            try:
                manifest = _read_json(manifest_path)
                infos.append(
                    RecoveryPointInfo(
                        name=name,
                        created_at=float(manifest.get("created_at", 0.0)),
                        source_directory=str(
                            manifest.get("source", {}).get("directory", "")
                        ),
                        complete=True,
                        manifest_path=manifest_path,
                    )
                )
            except (OSError, ValueError, TypeError):
                # A corrupt manifest behaves like an uncommitted point.
                infos.append(
                    RecoveryPointInfo(
                        name=name,
                        created_at=0.0,
                        source_directory="",
                        complete=False,
                        manifest_path=None,
                    )
                )
        else:
            infos.append(
                RecoveryPointInfo(
                    name=name,
                    created_at=0.0,
                    source_directory="",
                    complete=False,
                    manifest_path=None,
                )
            )
    return infos


def _load_index_locked(paths: dict[str, str]) -> dict[str, Any]:
    """Read the catalogue, rebuilding it from the point directories.

    The index is only a convenience cache: the point directories (and the
    presence of a manifest inside them) are the authoritative commit marker.
    A lost or stale index is reconstructed transparently.
    """
    infos = _scan_points(paths["points"])
    entries: dict[str, dict[str, Any]] = {}
    for info in infos:
        if not info.complete or info.manifest_path is None:
            continue
        try:
            manifest = _read_json(info.manifest_path)
        except (OSError, TypeError, json.JSONDecodeError):
            continue
        entries[info.name] = {
            "created_at": info.created_at,
            "source_directory": info.source_directory,
            "manifest": os.path.relpath(info.manifest_path, paths["base"]),
            "format": manifest.get("format", BACKUP_FORMAT_VERSION),
        }

    index = {
        "format": BACKUP_FORMAT_VERSION,
        "points": entries,
    }
    index_exists = os.path.isfile(paths["index"])
    index_on_disk: dict[str, Any] | None = None
    if index_exists:
        try:
            index_on_disk = _read_json(paths["index"])
        except (OSError, TypeError, json.JSONDecodeError):
            index_on_disk = None
    # The point directories are authoritative; a missing, corrupt or stale
    # index is (re)written so the medium stays self-describing.
    if (not index_exists) or index_on_disk != index:
        _atomic_write_text(
            paths["index"],
            paths["index_tmp"],
            json.dumps(index, sort_keys=True, separators=(",", ":")),
            fsync=True,
        )
    return index


# ---------------------------------------------------------------------------
# Content-addressed chunk store
# ---------------------------------------------------------------------------


def _store_blob(blobs_dir: str, chunk: bytes) -> tuple[str, bool]:
    """Write one chunk unless an identical blob already exists.

    Returns ``(sha256_hex, written)``. Blobs are immutable: a matching digest
    means identical bytes by construction, so the existing file is reused.
    """
    digest = hashlib.sha256(chunk).hexdigest()
    blob_path = _blob_path(blobs_dir, digest)
    if os.path.isfile(blob_path) and os.path.getsize(blob_path) == len(chunk):
        return digest, False
    shard_dir = os.path.dirname(blob_path)
    os.makedirs(shard_dir, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(prefix=".blob-", dir=shard_dir)
    try:
        _write_all(fd, chunk)
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp_path, blob_path)
    _fsync_directory(shard_dir)
    return digest, True


def _chunks(data: bytes) -> Iterator[bytes]:
    for offset in range(0, len(data), CHUNK_SIZE):
        yield data[offset : offset + CHUNK_SIZE]


def _store_log(blobs_dir: str, data: bytes) -> tuple[list[dict[str, Any]], int, int]:
    refs: list[dict[str, Any]] = []
    written = reused = 0
    for index, chunk in enumerate(_chunks(data)):
        digest, did_write = _store_blob(blobs_dir, chunk)
        written += int(did_write)
        reused += int(not did_write)
        refs.append(
            {
                "sha256": digest,
                "size": len(chunk),
                "offset": index * CHUNK_SIZE,
            }
        )
    return refs, written, reused


def _load_blob(blobs_dir: str, digest: str, expected_size: int) -> bytes:
    blob_path = _blob_path(blobs_dir, digest)
    try:
        with open(blob_path, "rb") as handle:
            data = handle.read()
    except FileNotFoundError as exc:
        raise BackupError(
            f"recovery point references missing blob {digest[:12]}...; "
            "the medium is incomplete"
        ) from exc
    actual = hashlib.sha256(data).hexdigest()
    if actual != digest:
        raise BackupError(
            f"blob {digest[:12]}... failed checksum verification "
            f"(expected {digest}, got {actual})"
        )
    if len(data) != expected_size:
        raise BackupError(
            f"blob {digest[:12]}... has size {len(data)}, expected {expected_size}"
        )
    return data


def _assemble_log(blobs_dir: str, refs: Sequence[dict[str, Any]], name: str) -> bytes:
    parts: list[bytes] = []
    expected_offset = 0
    for ref in refs:
        offset = int(ref["offset"])
        if offset != expected_offset:
            raise BackupError(f"non-contiguous chunk layout for {name}")
        chunk = _load_blob(blobs_dir, str(ref["sha256"]), int(ref["size"]))
        parts.append(chunk)
        expected_offset = offset + len(chunk)
    return b"".join(parts)


# ---------------------------------------------------------------------------
# Source capture (one committed state under the storage transaction lock)
# ---------------------------------------------------------------------------


def _validate_point_name(name: str) -> str:
    text = str(name)
    if not text or text in (".", "..") or "/" in text or os.sep in text:
        raise ValueError(
            "recovery point name must be a non-empty single path component "
            f"(got {name!r})"
        )
    if text != os.path.basename(text) or text in (_POINTS_DIRNAME, _BLOBS_DIRNAME):
        raise ValueError(f"invalid recovery point name: {name!r}")
    return text


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------


def backup_storage(
    storage: FileStorage,
    media_directory: str | Path,
    point_name: str,
    *,
    fsync: bool = True,
    replace: bool = False,
) -> BackupResult:
    """Create one recovery point of ``storage`` on an independent medium.

    :param storage: an opened :class:`FileStorage` (any number of processes
        may keep writing to its directory concurrently).
    :param media_directory: directory on the independent medium; created if
        absent. Multiple points of the same source (and even different
        sources) may share one medium.
    :param point_name: caller supplied recovery point name; must be a single
        path component.
    :param fsync: fsync every new blob, manifest and index update (default).
    :param replace: when true, overwrite an existing *complete* point of the
        same name; otherwise a :class:`BackupError` is raised. An interrupted
        (manifest-less) point of the same name is always replaced.
    :returns: :class:`BackupResult` with on-medium size accounting.

    The capture is one storage transaction, hence one complete committed
    state: concurrent deductions, reservations, settlements and reclamation
    are serialized against it through the same ``flock``, and only fully
    committed (length + CRC32 valid) log frames are copied.
    """

    name = _validate_point_name(point_name)
    if not isinstance(storage, FileStorage):
        raise TypeError("backup_storage requires a FileStorage instance")

    with _media_lock(media_directory):
        paths = _media_paths(media_directory)
        os.makedirs(paths["points"], exist_ok=True)
        os.makedirs(paths["blobs"], exist_ok=True)

        infos = _scan_points(paths["points"])
        incomplete = tuple(info.name for info in infos if not info.complete)
        point_dir = os.path.join(paths["points"], name)
        manifest_path = os.path.join(point_dir, _MANIFEST_NAME)
        if os.path.exists(point_dir):
            if os.path.isfile(manifest_path) and not replace:
                raise BackupError(
                    f"recovery point {name!r} already exists on "
                    f"{paths['base']!r}; pass replace=True to overwrite"
                )
            # Either an interrupted earlier attempt or an explicit replace:
            # remove the whole point directory before rewriting it.
            _remove_tree(point_dir)
        os.makedirs(point_dir, exist_ok=True)

        size_before = _directory_bytes(paths["base"])

        # One storage transaction = one linearization point. The media lock is
        # held but the storage flock is a different file, so no lock ordering
        # issue exists for writers that never take the media lock.
        captured = storage.capture_committed_state()
        # The point time uses the wall clock, not the (possibly injected)
        # storage clock, so catalogue ordering reflects real backup time.
        source_clock = time.time()

        window_refs, w_written, w_reused = _store_log(
            paths["blobs"], captured[LOG_NAME]
        )
        ledger_refs, l_written, l_reused = _store_log(
            paths["blobs"], captured[LEDGER_NAME]
        )
        state_bytes = captured[STATE_NAME]
        state_refs, s_written, s_reused = _store_log(paths["blobs"], state_bytes)
        chunks_written = w_written + l_written + s_written
        chunks_reused = w_reused + l_reused + s_reused

        # Defensive re-validation: what we stored must scan as the exact
        # committed prefixes, so a restore never sees a half update.
        window_check = _assemble_log(paths["blobs"], window_refs, LOG_NAME)
        ledger_check = _assemble_log(paths["blobs"], ledger_refs, LEDGER_NAME)
        if window_check != captured[LOG_NAME] or ledger_check != captured[LEDGER_NAME]:
            raise BackupError(  # pragma: no cover - pure in-memory round trip
                "internal error: captured logs failed reassembly check"
            )
        scan_frames(window_check)
        scan_ledger_frames(ledger_check)

        manifest = {
            "format": BACKUP_FORMAT_VERSION,
            "point": name,
            "created_at": source_clock,
            "source": {
                # Informational only: the standby is free to restore into any
                # empty directory, possibly on another machine/path.
                "directory": os.path.abspath(storage.directory),
            },
            "chunk_size": CHUNK_SIZE,
            "files": {
                LOG_NAME: {
                    "size": len(captured[LOG_NAME]),
                    "chunks": window_refs,
                },
                LEDGER_NAME: {
                    "size": len(captured[LEDGER_NAME]),
                    "chunks": ledger_refs,
                },
                STATE_NAME: {
                    "size": len(state_bytes),
                    "chunks": state_refs,
                },
            },
        }
        manifest_tmp = os.path.join(point_dir, _MANIFEST_TMP_NAME)
        _atomic_write_text(
            manifest_path,
            manifest_tmp,
            json.dumps(manifest, sort_keys=True, separators=(",", ":")),
            fsync=fsync,
        )
        _fsync_directory(point_dir)

        # Publish in the catalogue (rebuilt authoritatively from the points).
        _load_index_locked(paths)

        size_after = _directory_bytes(paths["base"])
        return BackupResult(
            point_name=name,
            media_directory=paths["base"],
            source_directory=os.path.abspath(storage.directory),
            created_at=source_clock,
            media_bytes_total=size_after,
            bytes_added=max(0, size_after - size_before),
            chunks_written=chunks_written,
            chunks_reused=chunks_reused,
            manifest_path=manifest_path,
            incomplete_points=incomplete,
        )


def inspect_recovery_point(
    media_directory: str | Path, point_name: str
) -> dict[str, Any]:
    """Return the verified manifest of one recovery point.

    Raises :class:`RecoveryPointNotFoundError` when the point directory does
    not exist and :class:`IncompleteRecoveryPointError` when it exists but was
    never fully committed (no readable manifest).
    """
    name = _validate_point_name(point_name)
    paths = _media_paths(media_directory)
    point_dir = os.path.join(paths["points"], name)
    if not os.path.isdir(point_dir):
        raise RecoveryPointNotFoundError(
            f"recovery point {name!r} not found on {paths['base']!r}"
        )
    manifest_path = os.path.join(point_dir, _MANIFEST_NAME)
    if not os.path.isfile(manifest_path):
        raise IncompleteRecoveryPointError(
            f"recovery point {name!r} on {paths['base']!r} is incomplete: "
            "its manifest was never committed; the point is not restorable"
        )
    try:
        manifest = _read_json(manifest_path)
    except (OSError, TypeError, json.JSONDecodeError) as exc:
        raise IncompleteRecoveryPointError(
            f"recovery point {name!r} has an unreadable manifest: {exc}"
        ) from exc
    if int(manifest.get("format", 0)) != BACKUP_FORMAT_VERSION:
        raise UnknownBackupFormatError(
            f"recovery point {name!r} uses unsupported format "
            f"{manifest.get('format')!r}"
        )
    return manifest


def list_recovery_points(media_directory: str | Path) -> list[RecoveryPointInfo]:
    """List every point on the medium, completed or interrupted.

    ``complete=False`` entries are leftovers of an interrupted point write and
    are explicitly not restorable. The catalogue index is rebuilt from the
    point directories when it is missing, corrupt or stale.
    """
    with _media_lock(media_directory):
        paths = _media_paths(media_directory)
        _load_index_locked(paths)
        return _scan_points(paths["points"])


def cleanup_incomplete_points(
    media_directory: str | Path,
) -> tuple[str, ...]:
    """Remove point directories that were never fully committed.

    Returns the removed point names. Completed points are never touched.
    """
    with _media_lock(media_directory):
        paths = _media_paths(media_directory)
        removed: list[str] = []
        for info in _scan_points(paths["points"]):
            if info.complete:
                continue
            _remove_tree(os.path.join(paths["points"], info.name))
            removed.append(info.name)
        if removed:
            _load_index_locked(paths)
        return tuple(removed)


def delete_recovery_point(media_directory: str | Path, point_name: str) -> None:
    """Delete one recovery point directory (shared blobs are retained).

    Blobs may be referenced by other points, so removing a point only deletes
    its own directory; the blob store is never garbage collected implicitly.
    """
    name = _validate_point_name(point_name)
    with _media_lock(media_directory):
        paths = _media_paths(media_directory)
        point_dir = os.path.join(paths["points"], name)
        if not os.path.isdir(point_dir):
            raise RecoveryPointNotFoundError(
                f"recovery point {name!r} not found on {paths['base']!r}"
            )
        _remove_tree(point_dir)
        _load_index_locked(paths)


def _remove_tree(path: str) -> None:
    """Directory removal without importing shutil at module call time."""
    if not os.path.isdir(path):
        try:
            os.unlink(path)
        except FileNotFoundError:
            pass
        return
    for root, dirs, files in os.walk(path, topdown=False):
        for filename in files:
            try:
                os.unlink(os.path.join(root, filename))
            except FileNotFoundError:
                pass
        for dirname in dirs:
            full = os.path.join(root, dirname)
            try:
                os.rmdir(full)
            except FileNotFoundError:
                pass
    try:
        os.rmdir(path)
    except FileNotFoundError:
        pass


def restore_backup(
    media_directory: str | Path,
    point_name: str,
    target_directory: str | Path,
    *,
    storage_options: dict[str, Any] | None = None,
) -> RestoreResult:
    """Restore one recovery point into an empty business directory.

    The standby needs nothing but the medium and the point name: every blob is
    checksum-verified while reassembling the exact committed bytes of
    ``window.log``, ``requests.log`` and ``state.json``. The returned opened
    :class:`FileStorage` is ready for ordinary deductions, reservations and
    settlements; reservation retries replay the verdicts stored in the ledger
    and open reservations keep their original deadlines. The standby's
    directory path may differ from the source path recorded in the manifest.

    :param target_directory: must not exist or be an empty directory.
    :param storage_options: forwarded to the opened :class:`FileStorage`.
    :raises RestoreTargetError: target exists and is non-empty / not a dir.
    :raises IncompleteRecoveryPointError: the point was never committed.
    :raises BackupError: a referenced blob is missing or corrupt.
    """

    name = _validate_point_name(point_name)
    paths = _media_paths(media_directory)
    manifest = inspect_recovery_point(media_directory, name)

    target = os.path.abspath(os.fspath(target_directory))
    if os.path.exists(target):
        if not os.path.isdir(target):
            raise RestoreTargetError(
                f"restore target {target!r} exists and is not a directory"
            )
        if os.listdir(target):
            raise RestoreTargetError(
                f"restore target {target!r} is not empty; refusing to overwrite "
                "an existing business directory"
            )
    os.makedirs(target, exist_ok=True)

    files = manifest.get("files")
    if not isinstance(files, dict) or not {LOG_NAME, LEDGER_NAME, STATE_NAME} <= set(
        files
    ):
        raise UnknownBackupFormatError(
            f"recovery point {name!r} manifest is missing file descriptors"
        )

    # Reassemble into temp files inside the target and publish each with an
    # atomic rename, so an interrupted restore never leaves a half-written
    # business file that could be mistaken for committed data.
    restored: dict[str, str] = {}
    try:
        for filename in _CAPTURED_FILES:
            descriptor = files[filename]
            refs = descriptor.get("chunks", [])
            data = _assemble_log(paths["blobs"], refs, filename)
            if len(data) != int(descriptor.get("size", -1)):
                raise BackupError(
                    f"restored {filename} size does not match the manifest"
                )
            if filename in (LOG_NAME, LEDGER_NAME):
                # A second, codec-level validation on the reassembled bytes.
                (_scan, valid_end) = (
                    scan_frames(data)
                    if filename == LOG_NAME
                    else scan_ledger_frames(data)
                )
                if valid_end != len(data):
                    raise BackupError(
                        f"restored {filename} ends with an uncommitted tail"
                    )
            tmp_path = os.path.join(target, f"{filename}.restore.tmp")
            fd = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
            try:
                if data:
                    _write_all(fd, data)
                os.fsync(fd)
            finally:
                os.close(fd)
            final_path = os.path.join(target, filename)
            os.replace(tmp_path, final_path)
            restored[filename] = final_path
        _fsync_directory(target)

        storage = FileStorage(target, **(storage_options or {}))
    except BaseException:
        # Roll back anything we published so the failed restore does not leave
        # a partially populated business directory.
        for filename in _CAPTURED_FILES:
            tmp_path = os.path.join(target, f"{filename}.restore.tmp")
            final_path = os.path.join(target, filename)
            for candidate in (tmp_path, final_path):
                try:
                    os.unlink(candidate)
                except FileNotFoundError:
                    pass
        raise

    return RestoreResult(
        point_name=name,
        media_directory=paths["base"],
        target_directory=target,
        storage=storage,
        manifest=manifest,
    )
