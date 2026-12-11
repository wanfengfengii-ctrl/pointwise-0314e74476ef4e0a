"""Core implementation of the stratalog station store.

Semantics (see the task statement):

* Every station owns one contiguous, station-wide operation numbering starting
  at 1.  Both ``put`` and ``clear`` consume exactly one number; clearing an
  empty point consumes one too.
* An operation on a point supersedes -- at this station, at that instant --
  every same-point interpretation currently visible here.  The exact set of
  superseded version ids is recorded in the durable journal frame, so replay
  and old-card redelivery can never resurrect a withdrawn interpretation.
* A card is a complete snapshot of the station's currently valid view.  Merging
  is a union of interpretation versions; local supersession tombstones filter
  the view.  Cards are self-checking and parsed completely before anything is
  persisted, so a truncated card leaves the library untouched.
"""

from __future__ import annotations

import os
import threading
import time
from pathlib import Path
from typing import Any

from . import _wire as W

META_NAME = "station.meta"
JOURNAL_NAME = "journal.log"
SNAPSHOT_NAME = "snapshot.bin"
SNAPSHOT_TMP_NAME = "snapshot.tmp"
JOURNAL_TMP_NAME = "journal.tmp"
META_TMP_NAME = "station.meta.tmp"

_CHUNK_DELAY_ENV = "STRALOG_COMPACT_CHUNK_DELAY_MS"
_CHUNK_BYTES_ENV = "STRALOG_COMPACT_CHUNK_BYTES"


class StratalogError(ValueError):
    """Base class for stratalog value errors (always a ValueError)."""


class CardError(StratalogError):
    """A card is truncated, corrupted or otherwise invalid."""


class StationMismatch(StratalogError):
    """A directory was opened for a different station number."""


def coerce_station(station: Any) -> int:
    """Accept ints and the friendly labels A/B/C (and 甲/乙/丙)."""
    if isinstance(station, bool):
        raise ValueError("station number must be an integer, not bool")
    if isinstance(station, int):
        sid = station
    elif isinstance(station, str):
        label = station.strip()
        labels = {
            "A": 1, "B": 2, "C": 3,
            "a": 1, "b": 2, "c": 3,
            "甲": 1, "乙": 2, "丙": 3,
        }
        if label in labels:
            sid = labels[label]
        elif label.isdigit():
            sid = int(label)
        else:
            raise ValueError(f"unsupported station identifier: {station!r}")
    else:
        raise ValueError("station number must be an integer")
    if not 1 <= sid <= 0x7FFFFFFF:
        raise ValueError("station number must be in [1, 2147483647]")
    return sid


def check_point(point: Any) -> bytes:
    if isinstance(point, str) or not isinstance(point, (bytes, bytearray, memoryview)):
        raise ValueError("point must be a 16-byte bytes value")
    raw = bytes(point)
    if len(raw) != W.POINT_LEN:
        raise ValueError(f"point must be exactly 16 bytes, got {len(raw)}")
    return raw


def check_mm(mm: Any) -> int:
    if isinstance(mm, bool) or not isinstance(mm, int):
        raise TypeError("depth mm must be a signed 32-bit integer")
    if not W.I32_MIN <= mm <= W.I32_MAX:
        raise ValueError("depth mm must fit signed int32 [-2147483648, 2147483647]")
    return mm


def fsync_directory(path: str) -> None:
    flags = os.O_RDONLY
    if hasattr(os, "O_DIRECTORY"):
        flags |= os.O_DIRECTORY
    fd = os.open(path, flags)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def atomic_write_file(path: str, data: bytes, tmp_name: str | None = None,
                      chunk_delay: float = 0.0, chunk_bytes: int = 1 << 16) -> None:
    """Write ``path`` via a temp file, fsync and atomic rename."""
    directory = os.path.dirname(path) or "."
    tmp_path = os.path.join(directory, tmp_name or (os.path.basename(path) + ".tmp"))
    fd = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        view = memoryview(data)
        offset = 0
        while offset < len(view):
            if chunk_delay:
                time.sleep(chunk_delay)
            chunk = view[offset:offset + chunk_bytes]
            written = 0
            while written < len(chunk):
                n = os.write(fd, chunk[written:])
                if n <= 0:
                    raise OSError("short write while persisting file")
                written += n
            offset += len(chunk)
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp_path, path)
    fsync_directory(directory)


class Station:
    """One station's independent directory-backed store."""

    def __init__(self, directory: str | os.PathLike[str], station: int) -> None:
        self._directory = os.path.abspath(os.fspath(directory))
        self._station = station
        self._lock = threading.RLock()
        self._compact_lock = threading.Lock()
        self._closed = False
        # point -> {(origin_station, op_seq): depth_mm}
        self._by_point: dict[bytes, dict[tuple[int, int], int]] = {}
        # point -> set of version ids superseded/cleared at this station
        self._dead: dict[bytes, set[tuple[int, int]]] = {}
        self._seq = 0  # last committed local operation number

        os.makedirs(self._directory, exist_ok=True)
        self._ensure_meta()
        self._recover()
        journal_path = os.path.join(self._directory, JOURNAL_NAME)
        self._jfd = os.open(journal_path, os.O_RDWR | os.O_CREAT | os.O_APPEND, 0o600)
        self._journal_size = os.fstat(self._jfd).st_size

    # -- construction / recovery -------------------------------------------

    @classmethod
    def open(cls, directory: str | os.PathLike[str], station: Any) -> "Station":
        return cls(directory, coerce_station(station))

    @property
    def station(self) -> int:
        return self._station

    @property
    def directory(self) -> str:
        return self._directory

    @property
    def op_count(self) -> int:
        """Number of local put/clear jobs committed so far (last op number)."""
        with self._lock:
            return self._seq

    def _ensure_meta(self) -> None:
        meta_path = os.path.join(self._directory, META_NAME)
        if os.path.exists(meta_path):
            with open(meta_path, "rb") as handle:
                blob = handle.read()
            try:
                recorded = W.decode_meta(blob)
            except W.WireError as exc:
                raise ValueError(f"station metadata in {self._directory} is corrupt: {exc}") from exc
            if recorded != self._station:
                raise StationMismatch(
                    f"directory {self._directory} belongs to station {recorded}, "
                    f"but open was requested for station {self._station}"
                )
            return
        atomic_write_file(meta_path, W.encode_meta(self._station), META_TMP_NAME)

    def _remove_stale_temps(self) -> None:
        for name in (SNAPSHOT_TMP_NAME, JOURNAL_TMP_NAME, META_TMP_NAME):
            try:
                os.unlink(os.path.join(self._directory, name))
            except FileNotFoundError:
                pass

    def _recover(self) -> None:
        self._remove_stale_temps()
        journal_path = os.path.join(self._directory, JOURNAL_NAME)
        if os.path.exists(journal_path):
            frames, valid_end = W.scan_journal(journal_path)
            file_size = os.path.getsize(journal_path)
            if valid_end < file_size:
                # Drop the torn / incomplete tail so future appends start at a
                # clean frame boundary (the stable prefix).
                fd = os.open(journal_path, os.O_RDWR)
                try:
                    os.ftruncate(fd, valid_end)
                    os.fsync(fd)
                finally:
                    os.close(fd)
                fsync_directory(self._directory)
        else:
            frames = []

        snapshot_path = os.path.join(self._directory, SNAPSHOT_NAME)
        if os.path.exists(snapshot_path):
            with open(snapshot_path, "rb") as handle:
                snapshot_blob = handle.read()
            try:
                snap_station, seq_count, live, dead = W.decode_snapshot(snapshot_blob)
            except W.WireError as exc:
                raise ValueError(f"compaction snapshot in {self._directory} is corrupt: {exc}") from exc
            if snap_station != self._station:
                raise StationMismatch("snapshot station does not match station metadata")
            self._seq = seq_count
            for point, origin_station, seq, mm in live:
                self._by_point.setdefault(point, {})[(origin_station, seq)] = mm
            for point, ids in dead.items():
                self._dead[point] = set(ids)

        # Frames are fold records carrying their exact supersession sets, so
        # replaying them on top of a snapshot (also after a crash in the
        # snapshot/journal swap window) is idempotent.
        for frame_type, body in frames:
            if frame_type in (W.FRAME_OP_PUT, W.FRAME_OP_CLEAR):
                op = W.decode_op_body(frame_type, body)
                seq = op["seq"]
                if seq > self._seq:
                    self._seq = seq
                point = op["point"]
                if frame_type == W.FRAME_OP_PUT:
                    self._by_point.setdefault(point, {})[(self._station, seq)] = op["mm"]
                if op["killed"]:
                    self._dead.setdefault(point, set()).update(op["killed"])
            elif frame_type == W.FRAME_CARD:
                _sender, entries = W.decode_card(body)
                for point, origin_station, seq, mm in entries:
                    self._by_point.setdefault(point, {})[(origin_station, seq)] = mm
            else:  # pragma: no cover - scanner only yields known frames
                raise ValueError(f"unknown journal frame type {frame_type}")

    # -- journal -------------------------------------------------------------

    def _append_frame(self, frame_type: int, body: bytes) -> None:
        frame = W.encode_frame(frame_type, body)
        view = memoryview(frame)
        while view:
            written = os.write(self._jfd, view)
            if written <= 0:
                raise OSError("short write to journal")
            view = view[written:]
        os.fsync(self._jfd)
        self._journal_size += len(frame)

    def _ensure_open(self) -> None:
        if self._closed:
            raise RuntimeError("stratalog station handle is closed")

    def _visible_ids(self, point: bytes) -> list[tuple[int, int]]:
        versions = self._by_point.get(point)
        if not versions:
            return []
        dead = self._dead.get(point)
        visible = [kid for kid in versions if not dead or kid not in dead]
        visible.sort()
        return visible

    def _effective_items(self, point: bytes) -> list[tuple[int, int, int]]:
        """Current valid ``(station, op_seq, mm)`` items for one point.

        Two rules compose:

        * explicit supersession/clear tombstones recorded by local jobs filter
          out withdrawn versions (this is what keeps old cards from reviving
          cleared interpretations);
        * for one originating station's successive jobs at the same point only
          its newest put version is current -- a station's own judgments are
          ordered revisions, not independent interpretations.  Cards are
          complete snapshots that may arrive out of order, so this fold is
          derived at read/pack time and needs no extra wire data.

        Interpretations made independently by different stations are all kept,
        even when their depths are equal.
        """
        versions = self._by_point.get(point)
        if not versions:
            return []
        dead = self._dead.get(point)
        newest: dict[int, tuple[int, int]] = {}
        for (origin_station, seq), mm in versions.items():
            if dead and (origin_station, seq) in dead:
                continue
            current = newest.get(origin_station)
            if current is None or seq > current[0]:
                newest[origin_station] = (seq, mm)
        items = [(origin_station, seq, mm)
                 for origin_station, (seq, mm) in newest.items()]
        items.sort(key=lambda item: (item[0], item[1]))
        return items

    # -- public API ----------------------------------------------------------

    def put(self, point: bytes, mm: int) -> int:
        """Record a new judgment ``mm`` for ``point``; return its op number."""
        p = check_point(point)
        depth = check_mm(mm)
        with self._lock:
            self._ensure_open()
            seq = self._seq + 1
            killed = self._visible_ids(p)
            body = W.encode_op_body(W.FRAME_OP_PUT, seq, p, killed, mm=depth)
            self._append_frame(W.FRAME_OP_PUT, body)
            self._seq = seq
            self._by_point.setdefault(p, {})[(self._station, seq)] = depth
            if killed:
                self._dead.setdefault(p, set()).update(killed)
            return seq

    def clear(self, point: bytes) -> int:
        """Withdraw the visible interpretation(s) of ``point``; op number."""
        p = check_point(point)
        with self._lock:
            self._ensure_open()
            seq = self._seq + 1
            killed = self._visible_ids(p)
            body = W.encode_op_body(W.FRAME_OP_CLEAR, seq, p, killed)
            self._append_frame(W.FRAME_OP_CLEAR, body)
            self._seq = seq
            if killed:
                self._dead.setdefault(p, set()).update(killed)
            return seq

    def read(self, point: bytes) -> tuple[list[tuple[int, int, int]], tuple[int, int] | None]:
        """Return ``(items, (min_mm, max_mm))`` for one point.

        Each item is ``(station_number, operation_number, depth_mm)`` sorted by
        station then operation number.  An empty point returns ``([], None)``.
        """
        p = check_point(point)
        with self._lock:
            self._ensure_open()
            items = self._effective_items(p)
            if not items:
                return [], None
            depths = [item[2] for item in items]
            return items, (min(depths), max(depths))

    def pack(self) -> bytes:
        """Return one complete, internally consistent card for this station."""
        with self._lock:
            self._ensure_open()
            entries: list[tuple[bytes, int, int, int]] = []
            for point in self._by_point:
                for station, seq, mm in self._effective_items(point):
                    entries.append((point, station, seq, mm))
            entries.sort(key=lambda entry: (entry[0], entry[1], entry[2]))
            return W.encode_card(self._station, entries)

    def take(self, card: bytes) -> None:
        """Merge a complete card into this station; always returns ``None``."""
        if isinstance(card, str):
            raise TypeError("card must be bytes")
        try:
            card_bytes = bytes(card)
        except (TypeError, ValueError) as exc:
            raise CardError("card must be bytes") from exc
        # Fully validate before any durable state change: a truncated card
        # raises and leaves the library exactly as it was.
        _sender, entries = W.decode_card(card_bytes)
        with self._lock:
            self._ensure_open()
            self._append_frame(W.FRAME_CARD, card_bytes)
            for point, origin_station, seq, mm in entries:
                self._by_point.setdefault(point, {})[(origin_station, seq)] = mm
        return None

    # -- compaction ----------------------------------------------------------

    def _live_entries(self) -> list[tuple[bytes, int, int, int]]:
        entries: list[tuple[bytes, int, int, int]] = []
        for point in self._by_point:
            for station, seq, mm in self._effective_items(point):
                entries.append((point, station, seq, mm))
        return entries

    def compact(self) -> None:
        """Quietly compact history into a checksummed snapshot.

        The expensive file write happens without the state lock, so concurrent
        ``put``/``read``/``pack`` calls keep working and each observes a complete
        moment.  The journal is then swapped to only the frames written after
        the snapshot cut.
        """
        with self._compact_lock:
            with self._lock:
                self._ensure_open()
                snapshot_blob = W.encode_snapshot(
                    self._station, self._seq, self._live_entries(), self._dead
                )
                cut = self._journal_size

            delay_ms = float(os.environ.get(_CHUNK_DELAY_ENV, "0") or "0")
            chunk_bytes = int(os.environ.get(_CHUNK_BYTES_ENV, str(1 << 16)) or str(1 << 16))
            atomic_write_file(
                os.path.join(self._directory, SNAPSHOT_NAME),
                snapshot_blob,
                SNAPSHOT_TMP_NAME,
                chunk_delay=delay_ms / 1000.0 if delay_ms > 0 else 0.0,
                chunk_bytes=max(1, chunk_bytes),
            )

            with self._lock:
                self._ensure_open()
                end = os.fstat(self._jfd).st_size
                suffix = b""
                if end > cut:
                    chunks: list[bytes] = []
                    offset = cut
                    while offset < end:
                        chunk = os.pread(self._jfd, min(1 << 20, end - offset), offset)
                        if not chunk:
                            break
                        chunks.append(chunk)
                        offset += len(chunk)
                    suffix = b"".join(chunks)
                self._swap_journal(suffix)
        return None

    def _swap_journal(self, suffix: bytes) -> None:
        """Replace journal.log with ``suffix`` (called with self._lock held)."""
        journal_path = os.path.join(self._directory, JOURNAL_NAME)
        tmp_path = os.path.join(self._directory, JOURNAL_TMP_NAME)
        fd = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        try:
            view = memoryview(suffix)
            while view:
                n = os.write(fd, view)
                if n <= 0:
                    raise OSError("short write while compacting journal")
                view = view[n:]
            os.fsync(fd)
        finally:
            os.close(fd)
        try:
            os.close(self._jfd)
        except OSError:
            pass
        os.replace(tmp_path, journal_path)
        fsync_directory(self._directory)
        self._jfd = os.open(journal_path, os.O_RDWR | os.O_CREAT | os.O_APPEND, 0o600)
        self._journal_size = len(suffix)

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            try:
                os.close(self._jfd)
            except OSError:
                pass

    def __enter__(self) -> "Station":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def __repr__(self) -> str:  # pragma: no cover - debugging aid
        return f"<stratalog.Station station={self._station} dir={self._directory} ops={self._seq}>"


def open_store(directory: str | os.PathLike[str], station: Any) -> Station:
    """Open (or create and reopen) one station's independent directory."""
    return Station.open(directory, station)
