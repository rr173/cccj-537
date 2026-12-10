"""
Local, directory-backed persistent moving-window storage for :mod:`limits`.

This is a drop-in :class:`~limits.storage.Storage` +
:class:`~limits.storage.base.MovingWindowSupport` implementation that keeps the
exact moving-window decision semantics of :class:`limits.storage.MemoryStorage`
but persists every confirmed deduction to a local directory, so that:

* reopening the same directory preserves confirmed deductions with their
  original timestamps (and therefore their original expiry instants);
* rejected deductions never touch the log;
* threads *and* processes contending for the last unit of one account are
  serialized by an in-process lock plus an ``flock(2)`` on ``LOCK``;
* a torn tail left by a power loss / kill is detected with a length prefix and
  CRC32 and discarded during recovery, while every fully committed frame is
  retained;
* :meth:`FileStorage.snapshot` returns an immutable
  :class:`WindowSnapshot` pinned to the committed state and wall-clock time at
  opening, independent of later writes, expirations and compaction;
* :meth:`FileStorage.compact` atomically rewrites the log without expired
  records, reclaiming disk space while already-open snapshots keep working
  from their in-memory copies.

On-disk layout (all inside the caller supplied directory)::

    LOCK          flock target (empty)
    window.log    append-only framed event log; atomically replaced by compact
    window.log.tmp  temporary file used by atomic compaction rewrites
    state.json    durable fixed-window counters + largest window seen

Wire format of ``window.log`` (little endian)::

    [u32 body_len][BODY][u32 crc32(prefix + BODY)]

    BODY = b"LMW1" | u8 version(=1) | u8 type(=1 event)
           | u64 seq | f64 timestamp_seconds | u32 units | u16 key_len | key_utf8

A frame is only considered committed once the full frame has been written and
fsynced. Recovery scans from the start and stops at the first truncated or
checksum-invalid frame; that tail is truncated (under the exclusive lock) so
the directory is ready for new appends.
"""

from __future__ import annotations

import fcntl
import json
import os
import struct
import threading
import time
import urllib.parse
import zlib
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, ClassVar, Iterator, Sequence

from ..errors import ConfigurationError
from ..util import WindowStats
from .base import MovingWindowSupport, Storage

__all__ = [
    "CompactionResult",
    "DirectoryStorage",
    "FileMovingWindowStorage",
    "FileStorage",
    "LocalMovingWindowStorage",
    "LocalStorage",
    "PersistentMovingWindowStorage",
    "PersistentStorage",
    "WindowSnapshot",
    "open_snapshot",
]

# ---------------------------------------------------------------------------
# On-disk frame codec
# ---------------------------------------------------------------------------

_MAGIC = b"LMW1"
_VERSION = 1
_TYPE_EVENT = 1
_HEADER = struct.Struct("<4sBBQdIH")
_HEADER_SIZE = _HEADER.size  # 28 bytes, no padding with '<'
_LEN_PREFIX = struct.Struct("<I")
_CRC = struct.Struct("<I")
_MIN_BODY = _HEADER_SIZE
_MAX_KEY_BYTES = 65535
_MAX_BODY = _HEADER_SIZE + _MAX_KEY_BYTES

LOG_NAME = "window.log"
TMP_LOG_NAME = "window.log.tmp"
LOCK_NAME = "lock"
STATE_NAME = "state.json"
STATE_TMP_NAME = "state.json.tmp"


@dataclass(frozen=True)
class Frame:
    """One committed moving-window record.

    A single :meth:`FileStorage.acquire_entry` call with ``amount == units`` is
    encoded as one frame; all ``units`` logical entries share one timestamp
    (mirroring :class:`~limits.storage.memory.Entry` batches).
    """

    seq: int
    at: float
    units: int
    key: str


@dataclass(frozen=True)
class CompactionResult:
    """Outcome of :meth:`FileStorage.compact`."""

    path: str
    bytes_after: int
    frames_kept: int
    units_kept: int
    units_dropped: int
    keys: int
    cutoff: float
    retention_seconds: float

    def __repr__(self) -> str:  # pragma: no cover - convenience
        return (
            "CompactionResult("
            f"bytes_after={self.bytes_after}, frames_kept={self.frames_kept}, "
            f"units_dropped={self.units_dropped}, keys={self.keys})"
        )


def encode_frame(seq: int, at: float, units: int, key: str) -> bytes:
    key_bytes = key.encode("utf-8")
    if len(key_bytes) > _MAX_KEY_BYTES:
        raise ValueError(f"rate limit key is too long ({len(key_bytes)} bytes)")
    if units < 1:
        raise ValueError("units must be a positive integer")
    body = _HEADER.pack(
        _MAGIC, _VERSION, _TYPE_EVENT, int(seq), float(at), int(units), len(key_bytes)
    ) + key_bytes
    prefix = _LEN_PREFIX.pack(len(body))
    crc = _CRC.pack(zlib.crc32(prefix + body) & 0xFFFFFFFF)
    return prefix + body + crc


def scan_frames(data: bytes) -> tuple[list[Frame], int]:
    """Parse a log prefix.

    Returns ``(frames, valid_end)`` where ``valid_end`` is the byte offset
    immediately after the last fully valid frame. Parsing stops at the first
    truncated, malformed or checksum-invalid frame (which is necessarily the
    torn tail of an interrupted append / compaction).
    """

    frames: list[Frame] = []
    pos = 0
    size = len(data)
    valid_end = 0

    while pos < size:
        if size - pos < _LEN_PREFIX.size:
            break
        (body_len,) = _LEN_PREFIX.unpack_from(data, pos)
        if body_len < _MIN_BODY or body_len > _MAX_BODY:
            break
        frame_end = pos + _LEN_PREFIX.size + body_len + _CRC.size
        if frame_end > size:
            break  # truncated frame
        body_start = pos + _LEN_PREFIX.size
        body = data[body_start : body_start + body_len]
        (stored_crc,) = _CRC.unpack_from(data, body_start + body_len)
        if (zlib.crc32(data[pos : body_start + body_len]) & 0xFFFFFFFF) != stored_crc:
            break  # corrupted / torn payload
        try:
            magic, version, ftype, seq, at, units, key_len = _HEADER.unpack_from(body, 0)
        except struct.error:
            break
        if (
            magic != _MAGIC
            or version != _VERSION
            or ftype != _TYPE_EVENT
            or units < 1
            or key_len != body_len - _HEADER_SIZE
        ):
            break
        key_bytes = body[_HEADER_SIZE:]
        try:
            key = key_bytes.decode("utf-8")
        except UnicodeDecodeError:
            break
        frames.append(Frame(seq=seq, at=at, units=units, key=key))
        pos = frame_end
        valid_end = pos

    return frames, valid_end


def _write_all(fd: int, data: bytes) -> None:
    view = memoryview(data)
    while view:
        written = os.write(fd, view)
        if written <= 0:  # pragma: no cover - defensive
            raise OSError("short write to window log")
        view = view[written:]


def _fsync_directory(path: str) -> None:
    fd = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _as_bool(value: Any, default: bool) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    text = str(value).strip().lower()
    if text in ("1", "true", "yes", "on", "y"):
        return True
    if text in ("0", "false", "no", "off", "n"):
        return False
    return default


def _resolve_directory(
    uri: str | Path | None,
    directory: str | Path | None,
    path: str | Path | None,
    options: dict[str, Any],
) -> str:
    explicit = directory if directory is not None else path
    if explicit is not None:
        return os.fspath(explicit)

    option_dir = options.pop("directory", None) if "directory" in options else None
    if option_dir is not None:
        return os.fspath(option_dir)

    if uri is None:
        raise ConfigurationError(
            "FileStorage requires a local directory: pass it as the first "
            "argument, directory=..., or use a file:///absolute/path URI"
        )
    if isinstance(uri, Path):
        return str(uri)
    if not isinstance(uri, str):
        raise ConfigurationError(f"invalid storage uri/directory: {uri!r}")

    if "://" not in uri:
        return uri  # a plain filesystem path

    parsed = urllib.parse.urlparse(uri)
    scheme = parsed.scheme.lower()
    if scheme not in ("file", "dir", "directory", "local", "persistent", "persistent-window"):
        raise ConfigurationError(
            f"FileStorage cannot handle scheme {scheme!r}; expected file:// or a plain directory"
        )
    dir_path = urllib.parse.unquote(parsed.path)
    if parsed.netloc and parsed.netloc.lower() != "localhost" and scheme == "file":
        # file://host/path (rare) -> treat host as the first path component
        dir_path = "/" + parsed.netloc + dir_path
    if not dir_path:
        raise ConfigurationError(f"file storage URI has no directory path: {uri!r}")
    return dir_path


# ---------------------------------------------------------------------------
# Window math (kept identical to limits.storage.memory.MemoryStorage)
# ---------------------------------------------------------------------------


def _newest_unit_timestamp(frames: Sequence[Frame] | Sequence[tuple[float, int]], index: int) -> float | None:
    """Timestamp of the unit at 0-based ``index`` in the newest-first expansion.

    Frames (or ``(at, units)`` tuples) are stored oldest-first; every unit in
    one batch shares its timestamp, exactly like the ``amount`` identical
    ``Entry`` objects prepended by ``MemoryStorage.acquire_entry``.
    """

    wanted = index + 1  # the (index+1)-th newest unit
    for item in reversed(frames):
        at, units = item.at, item.units if isinstance(item, Frame) else (item[0], item[1])
        if wanted <= units:
            return at
        wanted -= units
    return None


def can_acquire(
    frames: Sequence[Frame] | Sequence[tuple[float, int]],
    limit: int,
    expiry: float,
    amount: int,
    now: float,
) -> bool:
    """Pure decision mirroring the MemoryStorage / Lua moving-window check."""

    if amount > limit:
        return False
    candidate = _newest_unit_timestamp(frames, limit - amount)
    if candidate is not None and candidate >= now - expiry:
        return False
    return True


def window_view(
    frames: Sequence[Frame] | Sequence[tuple[float, int]], now: float, expiry: float
) -> tuple[float, int]:
    """Return ``(oldest_live_timestamp, live_unit_count)`` at ``now``.

    Mirrors :meth:`MemoryStorage.get_moving_window` (and the strategy's use of
    it): live units are those with ``timestamp > now - expiry``; when nothing
    is live the returned start is the oldest recorded timestamp (or ``now``
    for an empty key), matching ``events[-1].atime`` in MemoryStorage's
    newest-first list.
    """

    boundary = now - expiry
    live_count = 0
    oldest_live: float | None = None
    if frames:
        first = frames[0]
        oldest_at = first.at if isinstance(first, Frame) else first[0]
    else:
        oldest_at = now
    for item in frames:
        if isinstance(item, Frame):
            at, units = item.at, item.units
        else:
            at, units = item[0], item[1]
        if at > boundary:
            if oldest_live is None:
                oldest_live = at
            live_count += units
    if live_count > 0:
        return oldest_live if oldest_live is not None else oldest_at, live_count
    # Mirrors MemoryStorage: with zero live entries it returns the timestamp of
    # the oldest recorded entry (events[-1] in its newest-first list), or now
    # for a key with no history at all.
    return oldest_at, 0


# ---------------------------------------------------------------------------
# Immutable snapshot
# ---------------------------------------------------------------------------


class WindowSnapshot:
    """Read-only, time-pinned view of one :class:`FileStorage` directory.

    The snapshot copies the committed event timestamps at opening and records
    the wall-clock instant used for every window calculation. Later deductions,
    expirations and log compaction never affect it. The object is independent
    of the store that created it and may be queried from multiple threads.
    """

    def __init__(
        self,
        pinned_at: float,
        events: dict[str, list[tuple[float, int]]],
        *,
        source_directory: str | None = None,
        close_callback: Any = None,
    ) -> None:
        self._pinned_at = float(pinned_at)
        self._events: dict[str, list[tuple[float, int]]] = {
            key: list(frames) for key, frames in events.items()
        }
        self._source_directory = source_directory
        self._close_callback = close_callback
        self._closed = False

    # -- identity / lifecycle -------------------------------------------------

    @property
    def now(self) -> float:
        """The fixed window-time (epoch seconds) captured at opening."""
        return self._pinned_at

    #: Alias for :attr:`now`.
    timestamp = now  # type: ignore[assignment]

    @property
    def pinned_at(self) -> float:
        return self._pinned_at

    @property
    def source_directory(self) -> str | None:
        return self._source_directory

    @property
    def closed(self) -> bool:
        return self._closed

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._events.clear()
        callback = self._close_callback
        self._close_callback = None
        if callable(callback):
            callback()

    def __enter__(self) -> "WindowSnapshot":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def _require_open(self) -> None:
        if self._closed:
            raise RuntimeError("this WindowSnapshot has been closed")

    def keys(self) -> list[str]:
        """All account/rate-limit keys present in the pinned state."""
        self._require_open()
        return sorted(self._events)

    #: Alias matching the domain vocabulary ("accounts").
    accounts = keys

    # -- rule resolution ----------------------------------------------------

    @staticmethod
    def _resolve_rule(
        key: Any,
        limit: Any,
        expiry: Any,
        window: Any,
        item: Any,
    ) -> tuple[str, int, float]:
        # Pattern: remaining(rate_limit_item, identifier)
        if hasattr(key, "amount") and hasattr(key, "get_expiry"):
            rl_item = key
            account = limit if isinstance(limit, str) else expiry
            if account is None:
                raise TypeError("when passing a RateLimitItem, pass the account key too")
            return rl_item.key_for(account), int(rl_item.amount), float(rl_item.get_expiry())

        if item is not None:
            return item.key_for(key), int(item.amount), float(item.get_expiry())

        if limit is not None and hasattr(limit, "amount") and hasattr(limit, "get_expiry"):
            rl_item = limit
            return str(key), int(rl_item.amount), float(rl_item.get_expiry())

        if window is not None:
            expiry = window
        if expiry is None:
            raise TypeError("window/expiry (seconds) is required")
        if limit is None:
            raise TypeError("limit (max units per window) is required")
        return str(key), int(limit), float(expiry)

    # -- queries -------------------------------------------------------------

    def get_moving_window(
        self, key: str, limit: int | None = None, expiry: float | None = None
    ) -> tuple[float, int]:
        """Same return shape as ``Storage.get_moving_window`` at pinned time."""
        self._require_open()
        if limit is None and expiry is None:
            raise TypeError("get_moving_window(key, limit, expiry) requires limit and expiry")
        _, lim, exp = self._resolve_rule(key, limit, expiry, None, None)  # type: ignore[arg-type]
        return window_view(self._events.get(str(key), ()), self._pinned_at, exp)

    def window_stats(
        self, key: Any, limit: Any = None, expiry: Any = None, *, window: Any = None,
        item: Any = None,
    ) -> tuple[float, int]:
        """Return ``(reset_time, remaining)`` evaluated at the pinned instant."""
        self._require_open()
        rkey, lim, exp = self._resolve_rule(key, limit, expiry, window, item)
        start, count = window_view(self._events.get(rkey, ()), self._pinned_at, exp)
        return start + exp, lim - count

    def get_window_stats(self, item: Any, *identifiers: str) -> WindowStats:
        """Drop-in for ``MovingWindowRateLimiter.get_window_stats`` on a snapshot."""
        self._require_open()
        key = item.key_for(*identifiers)
        expiry = float(item.get_expiry())
        start, count = window_view(self._events.get(key, ()), self._pinned_at, expiry)
        return WindowStats(start + expiry, int(item.amount) - count)

    def remaining(
        self, key: Any = None, limit: Any = None, expiry: Any = None,
        *, window: Any = None, item: Any = None,
    ) -> int:
        """Remaining units at the snapshot's fixed time.

        Accepts ``remaining(account, limit, window)``, keyword ``window=``,
        a :class:`~limits.RateLimitItem` as the second positional argument,
        or ``remaining(rate_limit_item, account)``.
        """
        self._require_open()
        rkey, lim, exp = self._resolve_rule(key, limit, expiry, window, item)
        _, count = window_view(self._events.get(rkey, ()), self._pinned_at, exp)
        return max(0, lim - count)

    def used(
        self, key: Any = None, limit: Any = None, expiry: Any = None,
        *, window: Any = None, item: Any = None,
    ) -> int:
        """Units currently inside the window at the snapshot's fixed time."""
        self._require_open()
        rkey, lim, exp = self._resolve_rule(key, limit, expiry, window, item)
        _, count = window_view(self._events.get(rkey, ()), self._pinned_at, exp)
        return count

    #: Domain-friendly aliases.
    query = remaining
    get_remaining = remaining
    remaining_quota = remaining
    quota = remaining

    def __repr__(self) -> str:
        return (
            f"WindowSnapshot(at={self._pinned_at:.6f}, keys={len(self._events)}, "
            f"closed={self._closed})"
        )


# ---------------------------------------------------------------------------
# Storage backend
# ---------------------------------------------------------------------------


class FileStorage(Storage, MovingWindowSupport):
    """
    Directory-backed persistent moving-window storage.

    :param uri: ``file:///absolute/directory`` / ``dir://...`` /
        ``local://...`` / ``persistent://...`` or a plain directory path.
    :param directory: explicit local directory (takes precedence over ``uri``).
    :param wrap_exceptions: wrap backend errors in
        :class:`limits.errors.StorageError`.
    :param clock: optional zero-argument callable returning epoch seconds
        (defaults to :func:`time.time`); mainly useful for deterministic tests.
    :param fsync: fsync every committed frame and state rewrite (default
        ``True``). Disabling it is only appropriate for non-durable test runs.
    :param auto_compact_bytes: rewrite the log once it exceeds this many bytes
        after a commit (default 4 MiB; ``0``/``None`` disables).
    :param auto_compact_frames: rewrite the log once it holds more than this
        many frames (default 20000; ``0``/``None`` disables).
    """

    STORAGE_SCHEME: ClassVar[list[str]] = [
        "file",
        "dir",
        "directory",
        "local",
        "persistent",
        "persistent-window",
    ]

    def __init__(
        self,
        uri: str | Path | None = None,
        wrap_exceptions: bool = False,
        directory: str | Path | None = None,
        path: str | Path | None = None,
        *,
        clock: Any = None,
        fsync: bool | str = True,
        auto_compact_bytes: int | str | None = 4 * 1024 * 1024,
        auto_compact_frames: int | str | None = 20000,
        **options: Any,
    ) -> None:
        # Extract URI query options before the base class ignores unknown kwargs.
        query_options: dict[str, Any] = {}
        if isinstance(uri, str) and "://" in uri:
            parsed = urllib.parse.urlparse(uri)
            query_options = urllib.parse.parse_qs(parsed.query)
            query_options = {k: v[-1] for k, v in query_options.items()}

        def _opt(name: str, default: Any) -> Any:
            if name in options:
                return options.pop(name)
            if name in query_options:
                return query_options[name]
            return default

        fsync = _as_bool(_opt("fsync", fsync), True)
        auto_compact_bytes = self._coerce_int(
            _opt("auto_compact_bytes", auto_compact_bytes), 4 * 1024 * 1024
        )
        auto_compact_frames = self._coerce_int(
            _opt("auto_compact_frames", auto_compact_frames), 20000
        )
        clock_opt = _opt("clock", clock)
        if callable(clock_opt):
            clock = clock_opt

        self.directory = _resolve_directory(uri, directory, path, options)
        os.makedirs(self.directory, exist_ok=True)

        self._log_path = os.path.join(self.directory, LOG_NAME)
        self._tmp_log_path = os.path.join(self.directory, TMP_LOG_NAME)
        self._state_path = os.path.join(self.directory, STATE_NAME)
        self._state_tmp_path = os.path.join(self.directory, STATE_TMP_NAME)
        self._lock_path = os.path.join(self.directory, LOCK_NAME)

        self._fsync_enabled = fsync
        self._auto_compact_bytes = max(0, int(auto_compact_bytes or 0))
        self._auto_compact_frames = max(0, int(auto_compact_frames or 0))
        self._clock = clock if callable(clock) else None

        self._thread_lock = threading.RLock()
        self._lock_fd = os.open(self._lock_path, os.O_RDWR | os.O_CREAT, 0o644)

        self._events: dict[str, list[Frame]] = {}
        self._counters: dict[str, list[float]] = {}
        self._max_window = 0.0
        self._seq = 0
        self._log_ino: int | None = None
        self._scan_end = 0
        self._closed = False

        super().__init__(uri if isinstance(uri, str) else None, wrap_exceptions=wrap_exceptions, **options)

        self._initial_recovery()

    @staticmethod
    def _coerce_int(value: Any, default: int) -> int:
        if value is None:
            return default
        try:
            return int(value)
        except (TypeError, ValueError):
            return default

    # -- lifecycle / basics --------------------------------------------------

    @property
    def base_exceptions(self) -> type[Exception] | tuple[type[Exception], ...]:
        return (OSError, ValueError, struct.error, ConfigurationError)

    def _now(self) -> float:
        return self._clock() if self._clock is not None else time.time()

    def check(self) -> bool:
        """Return ``True`` when the directory is usable for persistence."""
        try:
            return os.path.isdir(self.directory) and os.access(self.directory, os.W_OK)
        except OSError:
            return False

    def close(self) -> None:
        """Release the lock file descriptor. Snapshots stay usable."""
        with self._thread_lock:
            if self._closed:
                return
            self._closed = True
            try:
                fcntl.flock(self._lock_fd, fcntl.LOCK_UN)
            except OSError:
                pass
            try:
                os.close(self._lock_fd)
            except OSError:
                pass

    def __enter__(self) -> "FileStorage":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def __repr__(self) -> str:
        return f"FileStorage({self.directory!r}, closed={self._closed})"

    # -- locking / recovery --------------------------------------------------

    @contextmanager
    def _txn(self) -> Iterator[None]:
        if self._closed:
            raise RuntimeError(f"storage {self!r} is closed")
        with self._thread_lock:
            fcntl.flock(self._lock_fd, fcntl.LOCK_EX)
            try:
                self._sync_disk_locked()
                yield
            finally:
                try:
                    fcntl.flock(self._lock_fd, fcntl.LOCK_UN)
                except OSError:
                    pass

    def _read_log_bytes(self, path: str | None = None) -> bytes:
        path = path or self._log_path
        try:
            with open(path, "rb") as fh:
                return fh.read()
        except FileNotFoundError:
            return b""

    def _truncate_tail_locked(self, valid_end: int) -> None:
        fd = os.open(self._log_path, os.O_RDWR)
        try:
            os.ftruncate(fd, valid_end)
            if self._fsync_enabled:
                os.fsync(fd)
        finally:
            os.close(fd)

    def _remove_stale_tmp_locked(self) -> None:
        for tmp in (self._tmp_log_path, self._state_tmp_path):
            try:
                os.unlink(tmp)
            except FileNotFoundError:
                pass
            except OSError:
                # A stale temp is harmless; compaction uses O_TRUNC/replace.
                pass

    def _apply_frames(self, frames: Sequence[Frame]) -> None:
        for frame in frames:
            self._events.setdefault(frame.key, []).append(frame)
            if frame.seq > self._seq:
                self._seq = frame.seq

    def _load_state_locked(self) -> None:
        try:
            with open(self._state_path, "r", encoding="utf-8") as fh:
                state = json.load(fh)
        except FileNotFoundError:
            return
        except (OSError, ValueError):
            # Corrupt state file: counters are reconstructable only via incr;
            # moving-window data lives in the log and is unaffected.
            return
        counters = state.get("counters")
        if isinstance(counters, dict):
            for key, value in counters.items():
                try:
                    self._counters[str(key)] = [float(value[0]), float(value[1])]
                except (TypeError, ValueError, IndexError):
                    continue
        try:
            self._max_window = float(state.get("max_window", 0.0) or 0.0)
        except (TypeError, ValueError):
            self._max_window = 0.0

    def _write_state_locked(self) -> None:
        payload = {
            "version": 1,
            "max_window": self._max_window,
            "counters": {k: list(v) for k, v in self._counters.items()},
        }
        data = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        fd = os.open(self._state_tmp_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
        try:
            _write_all(fd, data)
            if self._fsync_enabled:
                os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(self._state_tmp_path, self._state_path)
        if self._fsync_enabled:
            _fsync_directory(self.directory)

    def _initial_recovery(self) -> None:
        with self._thread_lock:
            fcntl.flock(self._lock_fd, fcntl.LOCK_EX)
            try:
                self._remove_stale_tmp_locked()
                data = self._read_log_bytes()
                frames, valid_end = scan_frames(data)
                if valid_end < len(data):
                    self._truncate_tail_locked(valid_end)
                self._events.clear()
                self._seq = 0
                self._apply_frames(frames)
                try:
                    st = os.stat(self._log_path)
                    self._log_ino = st.st_ino
                    self._scan_end = st.st_size
                except FileNotFoundError:
                    self._log_ino = None
                    self._scan_end = 0
                self._load_state_locked()
            finally:
                fcntl.flock(self._lock_fd, fcntl.LOCK_UN)

    def _sync_disk_locked(self) -> None:
        """Catch up with frames appended/replaced by other instances/processes."""
        try:
            st = os.stat(self._log_path)
        except FileNotFoundError:
            if self._log_ino is not None or self._events:
                # The log disappeared (external reset); trust the empty disk.
                self._events.clear()
                self._seq = 0
            self._log_ino = None
            self._scan_end = 0
            return

        if self._log_ino is None or st.st_ino != self._log_ino or st.st_size < self._scan_end:
            # File was atomically replaced (compaction/clear/reset) or
            # truncated externally: rebuild the authoritative index.
            data = self._read_log_bytes()
            frames, valid_end = scan_frames(data)
            if valid_end < len(data):
                self._truncate_tail_locked(valid_end)
                st = os.stat(self._log_path)
            self._events.clear()
            self._seq = 0
            self._apply_frames(frames)
            self._log_ino = st.st_ino
            self._scan_end = valid_end
            return

        if st.st_size > self._scan_end:
            with open(self._log_path, "rb") as fh:
                fh.seek(self._scan_end)
                chunk = fh.read()
            frames, consumed = scan_frames(chunk)
            self._apply_frames(frames)
            new_end = self._scan_end + consumed
            if new_end < st.st_size:
                # Torn tail from a crashed writer: repair before appending.
                self._truncate_tail_locked(new_end)
            self._scan_end = new_end

    def _append_frame_locked(self, frame_bytes: bytes) -> None:
        fd = os.open(self._log_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
        try:
            _write_all(fd, frame_bytes)
            if self._fsync_enabled:
                os.fsync(fd)
        finally:
            os.close(fd)
        st = os.stat(self._log_path)
        self._log_ino = st.st_ino
        self._scan_end = st.st_size

    def _note_window_locked(self, expiry: Any) -> None:
        try:
            window = float(expiry)
        except (TypeError, ValueError):
            return
        if window > self._max_window:
            self._max_window = window
            self._write_state_locked()

    def _total_frames_locked(self) -> int:
        return sum(len(frames) for frames in self._events.values())

    # -- MovingWindowSupport -------------------------------------------------

    def acquire_entry(
        self, key: str, limit: int, expiry: int, amount: int = 1
    ) -> bool:
        """Atomically check the moving window and persist one accepted batch.

        Semantics are identical to
        :meth:`limits.storage.memory.MemoryStorage.acquire_entry`: an
        ``amount > limit`` request is rejected without writing; otherwise the
        unit at newest-first position ``limit - amount`` decides whether the
        window is full.
        """

        limit_i = int(limit)
        amount_i = int(amount)
        expiry_f = float(expiry)
        if amount_i > limit_i:
            return False

        with self._txn():
            self._note_window_locked(expiry_f)
            frames = self._events.setdefault(str(key), [])
            now = self._now()
            if not can_acquire(frames, limit_i, expiry_f, amount_i, now):
                return False

            self._seq += 1
            frame = Frame(seq=self._seq, at=now, units=amount_i, key=str(key))
            self._append_frame_locked(encode_frame(frame.seq, frame.at, frame.units, frame.key))
            frames.append(frame)

            if self._auto_compact_bytes or self._auto_compact_frames:
                size = self._scan_end
                count = self._total_frames_locked()
                if (
                    (self._auto_compact_bytes and size >= self._auto_compact_bytes)
                    or (self._auto_compact_frames and count > self._auto_compact_frames)
                ):
                    if self._max_window > 0:
                        self._compact_locked()
            return True

    def get_moving_window(
        self, key: str, limit: int, expiry: int
    ) -> tuple[float, int]:
        """Return ``(oldest live timestamp, live count)`` using current time."""
        with self._txn():
            self._note_window_locked(float(expiry))
            frames = self._events.get(str(key), ())
            return window_view(frames, self._now(), float(expiry))

    # -- snapshots -----------------------------------------------------------

    def snapshot(self, *, now: float | None = None) -> WindowSnapshot:
        """Open an immutable read-only snapshot pinned to now.

        The snapshot copies the committed state and captures the current clock
        while holding the write lock, so its state and time are one
        linearization point.
        """

        with self._txn():
            pinned = self._now() if now is None else float(now)
            events = {
                key: [(frame.at, frame.units) for frame in frames]
                for key, frames in self._events.items()
            }
            return WindowSnapshot(pinned, events, source_directory=self.directory)

    #: Common aliases for opening a snapshot.
    open_snapshot = snapshot  # type: ignore[assignment]
    take_snapshot = snapshot  # type: ignore[assignment]
    create_snapshot = snapshot  # type: ignore[assignment]
    read_snapshot = snapshot  # type: ignore[assignment]
    get_snapshot = snapshot  # type: ignore[assignment]

    # -- reclamation / compaction -------------------------------------------

    def _rewrite_log_locked(self, new_events: dict[str, list[Frame]]) -> None:
        parts: list[bytes] = []
        for key, frames in new_events.items():
            for frame in frames:
                parts.append(encode_frame(frame.seq, frame.at, frame.units, key))
        payload = b"".join(parts)

        fd = os.open(self._tmp_log_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
        try:
            if payload:
                _write_all(fd, payload)
            if self._fsync_enabled:
                os.fsync(fd)
        finally:
            os.close(fd)
        os.replace(self._tmp_log_path, self._log_path)
        if self._fsync_enabled:
            _fsync_directory(self.directory)

        st = os.stat(self._log_path)
        self._events = new_events
        self._log_ino = st.st_ino
        self._scan_end = st.st_size

    def compact(
        self,
        *,
        now: float | None = None,
        retention_seconds: float | int | None = None,
    ) -> CompactionResult:
        """Reclaim space by atomically rewriting the log without expired frames.

        :param now: compaction time (defaults to the backend clock).
        :param retention_seconds: drop frames with
            ``timestamp <= now - retention``. Defaults to the largest window
            ever observed through this directory (persisted in ``state.json``),
            which is the safe retention for every rule used so far.
        """

        with self._txn():
            return self._compact_locked(now=now, retention_seconds=retention_seconds)

    def _compact_locked(
        self,
        *,
        now: float | None = None,
        retention_seconds: float | int | None = None,
    ) -> CompactionResult:
        current = self._now() if now is None else float(now)
        retention = (
            float(self._max_window)
            if retention_seconds is None
            else float(retention_seconds)
        )
        cutoff = current - retention

        new_events: dict[str, list[Frame]] = {}
        frames_kept = units_kept = units_dropped = 0
        for key, frames in self._events.items():
            kept: list[Frame] = []
            for frame in frames:
                if retention > 0 and frame.at <= cutoff:
                    units_dropped += frame.units
                    continue
                kept.append(frame)
                frames_kept += 1
                units_kept += frame.units
            if kept:
                new_events[key] = kept

        self._rewrite_log_locked(new_events)
        return CompactionResult(
            path=self._log_path,
            bytes_after=self._scan_end,
            frames_kept=frames_kept,
            units_kept=units_kept,
            units_dropped=units_dropped,
            keys=len(new_events),
            cutoff=cutoff,
            retention_seconds=retention,
        )

    # Domain aliases for the reclamation entry point.
    reclaim = compact
    reclaim_expired = compact
    reclaim_expired_space = compact
    vacuum = compact
    compact_expired = compact
    gc = compact

    def prune_expired(
        self, *, now: float | None = None, window: float | int | None = None
    ) -> CompactionResult:
        """Drop frames older than ``window`` (or the tracked max window)."""
        return self.compact(now=now, retention_seconds=window)

    # -- Storage ABC: fixed-window counters / maintenance ---------------------

    def incr(self, key: str, expiry: float, amount: int = 1) -> int:
        with self._txn():
            now = self._now()
            current = self._counters.get(str(key))
            if current is None or current[1] <= now:
                value = 0
                expire_at = now + float(expiry)
            else:
                value = int(current[0])
                expire_at = current[1]
            value += int(amount)
            if value == int(amount):
                # First increment establishes the expiry (MemoryStorage rule).
                expire_at = now + float(expiry)
            self._counters[str(key)] = [float(value), float(expire_at)]
            self._write_state_locked()
            return value

    def get(self, key: str) -> int:
        with self._txn():
            current = self._counters.get(str(key))
            if current is None:
                return 0
            if current[1] <= self._now():
                self._counters.pop(str(key), None)
                return 0
            return int(current[0])

    def get_expiry(self, key: str) -> float:
        with self._txn():
            current = self._counters.get(str(key))
            if current is None:
                return self._now()
            return float(current[1])

    def reset(self) -> int | None:
        with self._txn():
            num_items = max(len(self._counters), len(self._events))
            self._counters.clear()
            self._events.clear()
            self._seq = 0
            self._max_window = 0.0
            self._rewrite_log_locked({})
            self._write_state_locked()
            return num_items

    def clear(self, key: str) -> None:
        with self._txn():
            self._events.pop(str(key), None)
            self._counters.pop(str(key), None)
            self._rewrite_log_locked(self._events)
            self._write_state_locked()


def open_snapshot(
    directory: str | Path, *, now: float | None = None, **storage_options: Any
) -> WindowSnapshot:
    """Open a standalone :class:`WindowSnapshot` for ``directory``.

    The returned snapshot owns a private :class:`FileStorage` handle that is
    released when the snapshot is closed. Multiple calls open independent
    snapshots against the same directory.
    """

    store = FileStorage(directory, **storage_options)
    try:
        snapshot = store.snapshot(now=now)
    except BaseException:
        store.close()
        raise
    snapshot._close_callback = store.close  # type: ignore[attr-defined]
    return snapshot


# Descriptive aliases for callers that prefer the "persistent/local/directory"
# vocabulary. All names refer to the same canonical implementation.
PersistentStorage = FileStorage
PersistentMovingWindowStorage = FileStorage
LocalStorage = FileStorage
LocalMovingWindowStorage = FileStorage
DirectoryStorage = FileStorage
FileMovingWindowStorage = FileStorage
