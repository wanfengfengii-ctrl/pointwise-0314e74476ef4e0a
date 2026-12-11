"""Binary wire formats for stratalog.

Three on-disk / on-wire formats live here so that the store module only has to
deal with Python objects:

* exchange cards (``pack`` / ``take``) -- a compact, self-checking snapshot of
  the station's currently valid interpretations;
* journal frames (append-only WAL) -- local jobs and accepted raw cards;
* snapshot files (``compact``) -- a GC'd full state used for fast reopen and
  for the directory-size budget.

All multi-byte integers are little-endian; small counters use unsigned LEB128
(varint) so the common case costs one byte.
"""

from __future__ import annotations

import struct
import zlib
from typing import Iterator

POINT_LEN = 16
I32_MIN = -(1 << 31)
I32_MAX = (1 << 31) - 1

MAGIC_CARD = b"STRC"
CARD_VERSION = 1
MAGIC_META = b"STAM"
META_VERSION = 1
MAGIC_SNAP = b"STSNAP1"
SNAP_VERSION = 1

FRAME_OP_PUT = 1
FRAME_OP_CLEAR = 2
FRAME_CARD = 3

# A journal head (type byte + body) larger than this is treated as a torn or
# corrupt frame while scanning a recovery prefix.
MAX_FRAME_HEAD = 64 * 1024 * 1024


class WireError(ValueError):
    """Raised when a card, frame or snapshot is truncated or malformed."""


def enc_uvar(value: int) -> bytes:
    if isinstance(value, bool) or not isinstance(value, int):
        raise WireError("varint requires an int")
    if value < 0:
        raise WireError("varint requires a non-negative int")
    out = bytearray()
    while value >= 0x80:
        out.append((value & 0x7F) | 0x80)
        value >>= 7
    out.append(value)
    return bytes(out)


class Reader:
    """Strict sequential binary reader."""

    __slots__ = ("data", "pos")

    def __init__(self, data: bytes, pos: int = 0) -> None:
        self.data = data
        self.pos = pos

    def uvar(self) -> int:
        result = 0
        shift = 0
        data = self.data
        pos = self.pos
        while True:
            if pos >= len(data):
                raise WireError("truncated varint")
            byte = data[pos]
            pos += 1
            result |= (byte & 0x7F) << shift
            if not (byte & 0x80):
                self.pos = pos
                return result
            shift += 7
            if shift > 63:
                raise WireError("varint too long")

    def take(self, size: int) -> bytes:
        end = self.pos + size
        if end > len(self.data):
            raise WireError("truncated field")
        chunk = self.data[self.pos:end]
        self.pos = end
        return chunk

    def i32(self) -> int:
        raw = self.take(4)
        return struct.unpack("<i", raw)[0]

    def point(self) -> bytes:
        return self.take(POINT_LEN)

    @property
    def remaining(self) -> int:
        return len(self.data) - self.pos

    def eof(self) -> bool:
        return self.pos == len(self.data)


def _crc32(data: bytes) -> int:
    return zlib.crc32(data) & 0xFFFFFFFF


# ---------------------------------------------------------------------------
# Station meta file
# ---------------------------------------------------------------------------

def encode_meta(station: int) -> bytes:
    payload = MAGIC_META + bytes([META_VERSION]) + enc_uvar(station)
    return payload + struct.pack("<I", _crc32(payload))


def decode_meta(blob: bytes) -> int:
    if not isinstance(blob, (bytes, bytearray, memoryview)):
        raise WireError("meta must be bytes")
    data = bytes(blob)
    if len(data) < len(MAGIC_META) + 1 + 1 + 4:
        raise WireError("station meta truncated")
    payload, crc_raw = data[:-4], data[-4:]
    if struct.unpack("<I", crc_raw)[0] != _crc32(payload):
        raise WireError("station meta checksum mismatch")
    if payload[: len(MAGIC_META)] != MAGIC_META:
        raise WireError("station meta bad magic")
    if payload[len(MAGIC_META)] != META_VERSION:
        raise WireError("station meta unknown version")
    reader = Reader(payload, len(MAGIC_META) + 1)
    station = reader.uvar()
    if not reader.eof():
        raise WireError("station meta trailing bytes")
    return station


# ---------------------------------------------------------------------------
# Exchange cards
# ---------------------------------------------------------------------------

def encode_card(sender_station: int, entries: list[tuple[bytes, int, int, int]]) -> bytes:
    """Serialize a complete card.

    ``entries`` are ``(point, origin_station, op_number, depth_mm)``.  The
    caller is expected to pass the station's complete current valid view,
    sorted deterministically.
    """
    body = bytearray()
    body += MAGIC_CARD
    body += bytes([CARD_VERSION])
    body += enc_uvar(sender_station)
    body += enc_uvar(len(entries))
    for point, station, seq, mm in entries:
        if not isinstance(point, (bytes, bytearray, memoryview)) or len(point) != POINT_LEN:
            raise WireError("point must be exactly 16 bytes")
        if isinstance(mm, bool) or not isinstance(mm, int):
            raise WireError("depth must be an int")
        if not I32_MIN <= mm <= I32_MAX:
            raise WireError("depth must fit signed int32 millimetres")
        body += bytes(point)
        body += enc_uvar(station)
        body += enc_uvar(seq)
        body += struct.pack("<i", mm)
    return bytes(body) + struct.pack("<I", _crc32(bytes(body)))


def decode_card(card: bytes) -> tuple[int, list[tuple[bytes, int, int, int]]]:
    """Parse and checksum a card.  Any truncation/corruption raises WireError
    (a ValueError subclass) before the caller touches the store."""
    if isinstance(card, str) or not isinstance(card, (bytes, bytearray, memoryview)):
        raise WireError("card must be bytes")
    data = bytes(card)
    if len(data) < 4 + 1 + 1 + 1 + 4:
        raise WireError("card is truncated")
    if data[:4] != MAGIC_CARD:
        raise WireError("card bad magic")
    if data[4] != CARD_VERSION:
        raise WireError("card unsupported version")
    payload = data[:-4]
    if struct.unpack("<I", data[-4:])[0] != _crc32(payload):
        raise WireError("card checksum mismatch (truncated or corrupted)")
    reader = Reader(payload, 5)
    sender = reader.uvar()
    count = reader.uvar()
    if count > 1_000_000:
        raise WireError("card entry count implausible")
    entries: list[tuple[bytes, int, int, int]] = []
    for _ in range(count):
        point = reader.point()
        station = reader.uvar()
        seq = reader.uvar()
        mm = reader.i32()
        if station <= 0 or seq <= 0:
            raise WireError("card has invalid operation identity")
        entries.append((point, station, seq, mm))
    if not reader.eof():
        raise WireError("card has trailing bytes")
    return sender, entries


# ---------------------------------------------------------------------------
# Journal frames
# ---------------------------------------------------------------------------

def encode_frame(frame_type: int, body: bytes) -> bytes:
    head = bytes([frame_type]) + body
    return struct.pack("<I", len(head)) + head + struct.pack("<I", _crc32(head))


def encode_op_body(
    frame_type: int,
    seq: int,
    point: bytes,
    killed: list[tuple[int, int]],
    mm: int | None = None,
) -> bytes:
    if len(point) != POINT_LEN:
        raise WireError("point must be exactly 16 bytes")
    body = bytearray(enc_uvar(seq))
    body += point
    if frame_type == FRAME_OP_PUT:
        if mm is None or not I32_MIN <= mm <= I32_MAX:
            raise WireError("put depth must fit signed int32")
        body += struct.pack("<i", mm)
    elif frame_type != FRAME_OP_CLEAR:
        raise WireError("unknown op frame type")
    body += enc_uvar(len(killed))
    for station, op_seq in killed:
        body += enc_uvar(station)
        body += enc_uvar(op_seq)
    return bytes(body)


def decode_op_body(frame_type: int, body: bytes) -> dict:
    reader = Reader(body)
    seq = reader.uvar()
    point = reader.point()
    mm = reader.i32() if frame_type == FRAME_OP_PUT else None
    killed_count = reader.uvar()
    killed: list[tuple[int, int]] = []
    for _ in range(killed_count):
        killed.append((reader.uvar(), reader.uvar()))
    if not reader.eof():
        raise WireError("op frame has trailing bytes")
    return {"seq": seq, "point": point, "mm": mm, "killed": killed}


def iter_journal_frames(path: str) -> Iterator[tuple[int, bytes]]:
    """Yield ``(frame_type, body)`` for every complete, checksum-valid frame.

    Stops at the first torn/corrupt prefix boundary.  Also returns the byte
    offset immediately after the last valid frame via ``scan_journal``.
    """
    with open(path, "rb") as handle:
        while True:
            length_raw = handle.read(4)
            if not length_raw:
                return
            if len(length_raw) < 4:
                return
            head_len = struct.unpack("<I", length_raw)[0]
            if head_len < 1 or head_len > MAX_FRAME_HEAD:
                return
            head = handle.read(head_len)
            if len(head) < head_len:
                return
            crc_raw = handle.read(4)
            if len(crc_raw) < 4:
                return
            stored_crc = struct.unpack("<I", crc_raw)[0]
            if _crc32(head) != stored_crc:
                return
            yield head[0], head[1:]


def scan_journal(path: str) -> tuple[list[tuple[int, bytes]], int]:
    frames: list[tuple[int, bytes]] = []
    valid_end = 0
    with open(path, "rb") as handle:
        while True:
            offset = handle.tell()
            length_raw = handle.read(4)
            if not length_raw:
                valid_end = offset
                break
            if len(length_raw) < 4:
                break
            head_len = struct.unpack("<I", length_raw)[0]
            if head_len < 1 or head_len > MAX_FRAME_HEAD:
                break
            head = handle.read(head_len)
            if len(head) < head_len:
                break
            crc_raw = handle.read(4)
            if len(crc_raw) < 4:
                break
            if _crc32(head) != struct.unpack("<I", crc_raw)[0]:
                break
            frames.append((head[0], head[1:]))
            valid_end = handle.tell()
    return frames, valid_end


# ---------------------------------------------------------------------------
# Compaction snapshot
# ---------------------------------------------------------------------------

def encode_snapshot(
    station: int,
    seq_count: int,
    live: list[tuple[bytes, int, int, int]],
    dead: dict[bytes, set[tuple[int, int]]],
) -> bytes:
    payload = bytearray()
    payload += enc_uvar(station)
    payload += enc_uvar(seq_count)
    payload += enc_uvar(len(live))
    for point, origin_station, seq, mm in sorted(live, key=lambda e: (e[0], e[1], e[2])):
        payload += point
        payload += enc_uvar(origin_station)
        payload += enc_uvar(seq)
        payload += struct.pack("<i", mm)
    dead_items = sorted(dead.items(), key=lambda kv: kv[0])
    payload += enc_uvar(len(dead_items))
    for point, ids in dead_items:
        payload += point
        payload += enc_uvar(len(ids))
        for station, seq in sorted(ids):
            payload += enc_uvar(station)
            payload += enc_uvar(seq)
    compressed = zlib.compress(bytes(payload), 9)
    head = MAGIC_SNAP + bytes([SNAP_VERSION, 1]) + compressed
    return head + struct.pack("<I", _crc32(head))


def decode_snapshot(blob: bytes) -> tuple[int, int, list[tuple[bytes, int, int, int]], dict[bytes, set[tuple[int, int]]]]:
    data = bytes(blob)
    if len(data) < len(MAGIC_SNAP) + 2 + 4:
        raise WireError("snapshot truncated")
    if data[: len(MAGIC_SNAP)] != MAGIC_SNAP:
        raise WireError("snapshot bad magic")
    version = data[len(MAGIC_SNAP)]
    flags = data[len(MAGIC_SNAP) + 1]
    if version != SNAP_VERSION or flags != 1:
        raise WireError("snapshot unsupported format")
    payload_end = len(data) - 4
    if struct.unpack("<I", data[-4:])[0] != _crc32(data[:payload_end]):
        raise WireError("snapshot checksum mismatch")
    try:
        payload = zlib.decompress(data[len(MAGIC_SNAP) + 2:payload_end])
    except zlib.error as exc:
        raise WireError("snapshot compression corrupted") from exc
    reader = Reader(payload)
    station = reader.uvar()
    seq_count = reader.uvar()
    live_count = reader.uvar()
    live: list[tuple[bytes, int, int, int]] = []
    for _ in range(live_count):
        point = reader.point()
        origin_station = reader.uvar()
        seq = reader.uvar()
        mm = reader.i32()
        live.append((point, origin_station, seq, mm))
    dead_count = reader.uvar()
    dead: dict[bytes, set[tuple[int, int]]] = {}
    for _ in range(dead_count):
        point = reader.point()
        id_count = reader.uvar()
        ids = set()
        for _ in range(id_count):
            ids.add((reader.uvar(), reader.uvar()))
        dead[point] = ids
    if not reader.eof():
        raise WireError("snapshot trailing bytes")
    return station, seq_count, live, dead
