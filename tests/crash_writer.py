"""Unbounded high-volume writer used by the SIGKILL durability test.

Runs as a subprocess and is killed with SIGKILL by the test orchestrator.
Every frame is appended and fsynced by stratalog before this loop continues,
so the recovered journal contains a stable prefix of complete jobs.
"""

from __future__ import annotations

import struct
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO))

import stratalog  # noqa: E402


def crash_point(i: int) -> bytes:
    return b"LOOP" + struct.pack("<I", i & 0xFFFFFFFF) + b"\x00" * 8


def main() -> int:
    directory = sys.argv[1]
    station = int(sys.argv[2])
    progress_path = Path(sys.argv[3]) if len(sys.argv) > 3 else None
    st = stratalog.open(directory, station)
    i = 0
    while True:
        point = crash_point(i)
        st.put(point, i & 0x7FFFFFFF)
        if i % 2 == 0:
            st.clear(point)
        i += 1
        if progress_path is not None and i % 128 == 0:
            progress_path.write_text(str(i), encoding="ascii")


if __name__ == "__main__":
    raise SystemExit(main())
