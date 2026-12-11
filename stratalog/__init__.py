"""stratalog -- pointwise geological boundary interpretation store.

Usage::

    import stratalog

    a = stratalog.open("/data/station_a", 1)   # station A / 甲站
    b = stratalog.open("/data/station_b", 2)   # station B / 乙站
    c = stratalog.open("/data/station_c", 3)   # station C / 丙站

    point = bytes.fromhex("00112233445566778899aabbccddeeff")  # exactly 16 bytes

    op = a.put(point, 100)     # -> continuous station-wide op number (>= 1)
    card = a.pack()            # complete exchange card (bytes)
    b.take(card)               # merge a whole card; returns None
    op = a.clear(point)        # withdraw; also consumes an op number

    items, bounds = a.read(point)
    # items == [(station_number, op_number, depth_mm), ...] sorted
    # bounds == (min_depth, max_depth) or None when the point is empty

    a.compact()                # GC history into a snapshot (concurrency-safe)
    a.close()

Reopening the same directory continues the same station; opening it with a
different station number raises ValueError.  Truncated cards raise ValueError
and leave the existing library unchanged.
"""

from __future__ import annotations

from ._core import (
    CardError,
    Station,
    StationMismatch,
    StratalogError,
    check_mm,
    check_point,
    coerce_station,
    open_store,
)
from ._wire import POINT_LEN, I32_MAX, I32_MIN

__all__ = [
    "open",
    "Station",
    "StratalogError",
    "CardError",
    "StationMismatch",
    "check_point",
    "check_mm",
    "coerce_station",
    "POINT_LEN",
    "I32_MIN",
    "I32_MAX",
    "__version__",
]

__version__ = "1.0.0"


def open(directory, station):  # noqa: A001 - the public entry point is stratalog.open
    """Open one station's independent directory.

    The directory is created if missing.  A fresh directory starts empty;
    reopening an existing directory continues its state.  ``station`` is the
    station number (1/2/3 for A/B/C; the labels ``"A"``/``"B"``/``"C"`` and
    ``"甲"``/``"乙"``/``"丙"`` are accepted as aliases).  A station-number
    mismatch against the directory metadata raises ValueError.
    """
    return open_store(directory, station)
