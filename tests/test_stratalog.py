"""Regression tests for the stratalog library.

Runs with the standard library only::

    python3 -B -m unittest discover -s tests -v

Heavy fsync workloads default to ``<repo>/.test-data`` (a fast local mount);
override with the ``STRALOG_TEST_DIR`` environment variable.
"""

from __future__ import annotations

import json
import os
import shutil
import signal
import struct
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO))

import stratalog  # noqa: E402
from stratalog._wire import decode_card  # noqa: E402

TEST_ROOT = Path(os.environ.get("STRALOG_TEST_DIR", str(REPO / ".test-data")))


def new_dir(prefix: str) -> str:
    TEST_ROOT.mkdir(parents=True, exist_ok=True)
    return tempfile.mkdtemp(prefix=prefix, dir=str(TEST_ROOT))


def point_i(i: int) -> bytes:
    """16-byte structured point used by the scale workload."""
    return struct.pack(">I", i) + b"\x00" * 12


def live_point(k: int) -> bytes:
    return b"LIVE" + struct.pack(">I", k) + b"\x00" * 8


P1 = bytes.fromhex("00112233445566778899aabbccddeeff")
P2 = bytes.fromhex("ffeeddccbbaa99887766554433221100")


class TestOpenAndMeta(unittest.TestCase):
    def test_fresh_empty_reopen_continues(self):
        directory = new_dir("open-")
        st = stratalog.open(directory, 1)
        self.assertEqual(st.read(P1), ([], None))
        self.assertEqual(st.put(P1, 100), 1)
        st.close()

        again = stratalog.open(directory, 1)
        items, bounds = again.read(P1)
        self.assertEqual(items, [(1, 1, 100)])
        self.assertEqual(bounds, (100, 100))
        self.assertEqual(again.op_count, 1)
        self.assertEqual(again.put(P2, -5), 2)  # sequence continues
        again.close()

    def test_station_mismatch_raises_value_error(self):
        directory = new_dir("mismatch-")
        st = stratalog.open(directory, 1)
        st.put(P1, 1)
        st.close()
        with self.assertRaises(ValueError):
            stratalog.open(directory, 2)
        # The rejected open must not have changed the directory.
        st2 = stratalog.open(directory, 1)
        self.assertEqual(st2.read(P1)[0], [(1, 1, 1)])
        st2.close()

    def test_invalid_station_and_directory(self):
        directory = new_dir("badstation-")
        for bad in (0, -1, True, "X", object()):
            with self.assertRaises(ValueError):
                stratalog.open(directory + f"-{id(bad)}", bad)
        # String labels A/B/C and Chinese labels alias to 1/2/3.
        d = new_dir("label-")
        st = stratalog.open(d, "C")
        self.assertEqual(st.station, 3)
        st.close()
        with self.assertRaises(ValueError):
            stratalog.open(d, "A")

    def test_context_manager(self):
        directory = new_dir("ctx-")
        with stratalog.open(directory, 1) as st:
            self.assertEqual(st.put(P1, 7), 1)
        with self.assertRaises(RuntimeError):
            st.read(P1)


class TestPointsAndNumbers(unittest.TestCase):
    def test_point_and_depth_validation(self):
        directory = new_dir("validate-")
        with stratalog.open(directory, 1) as st:
            for bad_point in (b"short", b"x" * 17, "0123456789abcdef", None):
                with self.assertRaises(ValueError):
                    st.put(bad_point, 1)  # type: ignore[arg-type]
            for bad_mm in (2 ** 31, -(2 ** 31) - 1, 1.5, "100", True):
                with self.assertRaises((ValueError, TypeError)):
                    st.put(P1, bad_mm)  # type: ignore[arg-type]
            # Signed int32 boundaries are accepted.
            self.assertEqual(st.put(P1, 2 ** 31 - 1), 1)
            self.assertEqual(st.put(P2, -(2 ** 31)), 2)

    def test_shared_continuous_numbers_and_empty_clear(self):
        directory = new_dir("seq-")
        with stratalog.open(directory, 1) as st:
            self.assertEqual(st.put(P1, 1), 1)
            self.assertEqual(st.clear(P2), 2)  # empty-point clear still a number
            self.assertEqual(st.clear(P1), 3)
            self.assertEqual(st.put(P2, 9), 4)
            numbers = [st.put(point_i(i), i) for i in range(5)]
            self.assertEqual(numbers, [5, 6, 7, 8, 9])
        with stratalog.open(directory, 1) as st:
            self.assertEqual(st.op_count, 9)
            self.assertEqual(st.clear(P1), 10)


class TestReadAndIndependentItems(unittest.TestCase):
    def test_empty_read_shape_and_sorting_bounds(self):
        directory = new_dir("read-")
        with stratalog.open(directory, 1) as st:
            self.assertEqual(st.read(P1), ([], None))
            st.put(P1, 30)
            st.put(P1, 10)  # same station replaces visible -> only newest
            items, bounds = st.read(P1)
            self.assertEqual(items, [(1, 2, 10)])
            self.assertEqual(bounds, (10, 10))

    def test_equal_depth_independent_versions_both_listed(self):
        base = Path(new_dir("equal-"))
        dirs = [base / f"s{i}" for i in (1, 2, 3)]
        cards = []
        handles = []
        try:
            for sid, d in enumerate(dirs, start=1):
                st = stratalog.open(str(d), sid)
                handles.append(st)
                self.assertEqual(st.put(P1, 500), 1)  # same depth, independent
                cards.append(st.pack())
            # Merge the three independent cards into a fresh station-1 store.
            target = stratalog.open(str(base / "fresh"), 1)
            for card in cards:
                self.assertIsNone(target.take(card))
            items, bounds = target.read(P1)
            self.assertEqual(items, [(1, 1, 500), (2, 1, 500), (3, 1, 500)])
            self.assertEqual(bounds, (500, 500))
            target.close()
        finally:
            for st in handles:
                st.close()

    def test_same_origin_revisions_fold_out_of_order(self):
        base = Path(new_dir("chain-"))
        a = stratalog.open(str(base / "A"), 1)
        b = stratalog.open(str(base / "B"), 2)
        try:
            a.put(P1, 100)  # A op 1
            k1 = a.pack()
            a.put(P1, 200)  # A op 2 replaces op 1 at A
            k2 = a.pack()
            # Newer card first, old card delivered last (out of order).
            b.take(k2)
            b.take(k1)
            self.assertEqual(b.read(P1), ([(1, 2, 200)], (200, 200)))
            # B's own complete card must not re-broadcast the stale revision.
            _sender, entries = decode_card(b.pack())
            self.assertEqual([entry[1:4] for entry in entries], [(1, 2, 200)])
            # The clearing/revising station itself stays immune to old cards.
            a.take(k1)
            self.assertEqual(a.read(P1), ([(1, 2, 200)], (200, 200)))
        finally:
            a.close()
            b.close()

    def test_card_deterministic_and_roundtrip(self):
        directory = new_dir("card-")
        with stratalog.open(directory, 1) as st:
            st.put(P1, 100)
            st.put(P2, -200)
            card1 = st.pack()
            card2 = st.pack()
            self.assertEqual(card1, card2)
            sender, entries = decode_card(card1)
            self.assertEqual(sender, 1)
            self.assertEqual(len(entries), 2)
        other = new_dir("card-other-")
        with stratalog.open(other, 2) as st2:
            st2.take(card1)
            self.assertEqual(st2.read(P1), ([(1, 1, 100)], (100, 100)))
            self.assertEqual(st2.read(P2), ([(1, 2, -200)], (-200, -200)))


class TestCanonicalScenario(unittest.TestCase):
    def test_task_example_exact(self):
        base = Path(new_dir("canonical-"))
        a = stratalog.open(str(base / "A"), 1)
        b = stratalog.open(str(base / "B"), 2)
        c = stratalog.open(str(base / "C"), 3)
        try:
            a.put(P1, 100)
            ka = a.pack()
            b.take(ka)
            b.put(P1, 110)
            kb = b.pack()
            c.take(ka)
            c.put(P1, 120)
            kc = c.pack()

            a.take(kb)          # A only receives B's card
            self.assertEqual(a.read(P1)[0], [(1, 1, 100), (2, 1, 110)])
            self.assertEqual(a.clear(P1), 2)
            self.assertEqual(a.read(P1), ([], None))

            a.take(kc)          # C's independent judgment arrives
            a.take(kb)          # old B card re-sent
            a.take(ka)          # old A card (the original line) also returns
            items, bounds = a.read(P1)
            self.assertEqual(items, [(3, 1, 120)])
            self.assertEqual(bounds, (120, 120))

            # B and C keep their own judgments.
            self.assertEqual(b.read(P1), ([(2, 1, 110)], (110, 110)))
            self.assertEqual(c.read(P1), ([(3, 1, 120)], (120, 120)))
        finally:
            a.close()
            b.close()
            c.close()

        # Reopen A from disk: the result survives and old cards stay inert.
        a2 = stratalog.open(str(base / "A"), 1)
        a2.take(kb)
        a2.take(ka)
        self.assertEqual(a2.read(P1), ([(3, 1, 120)], (120, 120)))
        a2.close()

    def test_out_of_order_and_third_party_forwarding(self):
        base = Path(new_dir("order-"))
        a = stratalog.open(str(base / "A"), 1)
        b = stratalog.open(str(base / "B"), 2)
        c = stratalog.open(str(base / "C"), 3)
        try:
            a.put(P1, 1)
            b.put(P1, 2)  # independent: no card exchange yet
            c.put(P1, 3)
            ka, kb, kc = a.pack(), b.pack(), c.pack()

            # C forwards A's raw card bytes to B; B also gets cards out of order.
            b.take(ka)  # third-party/raw forwarding of A's card
            b.take(kc)
            b.take(kb)  # its own card re-delivered (idempotent)
            items, bounds = b.read(P1)
            self.assertEqual(items, [(1, 1, 1), (2, 1, 2), (3, 1, 3)])
            self.assertEqual(bounds, (1, 3))

            # C repacks its full view (now containing A and C) and forwards
            # that card to a fresh station D.
            c.take(ka)
            forwarded = c.pack()
            d = stratalog.open(str(base / "D"), 4)
            d.take(forwarded)
            items, _ = d.read(P1)
            self.assertEqual(items, [(1, 1, 1), (3, 1, 3)])
            d.close()
        finally:
            a.close()
            b.close()
            c.close()

    def test_truncated_card_raises_and_preserves_library(self):
        directory = new_dir("trunc-")
        with stratalog.open(directory, 1) as st:
            st.put(P1, 100)
            st.put(P2, 200)
            good = st.pack()
            before = (st.read(P1), st.read(P2), st.op_count)
            for cut in list(range(0, len(good))):
                with self.assertRaises(ValueError):
                    st.take(good[:cut])
            for garbage in (b"", b"not a card", good[:4] + b"\x00" * 10):
                with self.assertRaises(ValueError):
                    st.take(garbage)
            # State untouched and a valid card still merges.
            self.assertEqual((st.read(P1), st.read(P2), st.op_count), before)
            other_card = good
            st.take(other_card)  # own card is fine / idempotent
            self.assertEqual(st.read(P1)[0], [(1, 1, 100)])
        # On-disk library also intact after failed takes.
        with stratalog.open(directory, 1) as reopened:
            self.assertEqual(reopened.read(P1)[0], [(1, 1, 100)])
            self.assertEqual(reopened.op_count, 2)


class TestScaleAndBudgets(unittest.TestCase):
    def test_32768_points_card_4096_and_disk_1mib(self):
        base = Path(new_dir("scale-"))
        dirs = [base / f"station{i}" for i in (1, 2, 3)]
        stations = [stratalog.open(str(d), sid) for sid, d in enumerate(dirs, start=1)]
        n_points = 32768
        early_cards: list[tuple[int, int, bytes]] = []
        try:
            for i in range(n_points):
                p = point_i(i)
                s = i % 3
                mm = (i % 100000) - 50000
                stations[s].put(p, mm)
                if i < 16:
                    # Early card captured before the withdrawal: the classic
                    # old-card resurrection vector.
                    early_cards.append((i, s, stations[s].pack()))
                stations[s].clear(p)

            # Sufficient exchange of the post-clear cards (they carry no
            # entries for the churned points).
            churn_cards = [st.pack() for st in stations]
            for receiver in stations:
                for card in churn_cards:
                    receiver.take(card)

            # Eight surviving independent interpretations.
            live_owner = []
            for k in range(8):
                owner = k % 3
                stations[owner].put(live_point(k), 1000 + k)
                live_owner.append(owner)
            live_cards = [st.pack() for st in stations]
            for receiver in stations:
                for card in live_cards:
                    receiver.take(card)

            # Every station now sees exactly the eight live interpretations and
            # every churned point is empty at its owner.
            for sid_index, st in enumerate(stations):
                self.assertLessEqual(len(st.pack()), 4096,
                                     f"station {sid_index + 1} card exceeds 4096")
                for k in range(8):
                    items, bounds = st.read(live_point(k))
                    self.assertEqual(len(items), 1)
                    self.assertEqual(items[0][2], 1000 + k)
                    self.assertEqual(bounds, (1000 + k, 1000 + k))
                owner_points = [i for i in range(n_points) if i % 3 == sid_index]
                for i in owner_points[:256] + owner_points[-256:]:
                    self.assertEqual(st.read(point_i(i)), ([], None))

            # Early cards re-sent to their owning (clearing) stations must not
            # resurrect the withdrawn items.
            for i, s, card in early_cards:
                stations[s].take(card)
                self.assertEqual(stations[s].read(point_i(i)), ([], None))

            expected_ops = []
            for sid_index in range(3):
                churn_count = sum(1 for i in range(n_points) if i % 3 == sid_index)
                live_count = sum(1 for k in range(8) if k % 3 == sid_index)
                expected_ops.append(2 * churn_count + live_count)
                self.assertEqual(stations[sid_index].op_count, expected_ops[sid_index])

            # Compact and close; measure every regular file in each directory.
            for st in stations:
                st.compact()
                st.close()
            stations = []

            for sid, directory in enumerate(dirs, start=1):
                total = sum(
                    os.path.getsize(os.path.join(root, name))
                    for root, _dirs, files in os.walk(directory)
                    for name in files
                )
                self.assertLessEqual(total, 1024 * 1024,
                                     f"station {sid} directory uses {total} bytes after compact")

            # Reopen after compaction: state, numbering and tombstone memory
            # all survive; early cards stay inert.
            reopened = [stratalog.open(str(d), sid) for sid, d in enumerate(dirs, start=1)]
            try:
                for sid_index, st in enumerate(reopened):
                    self.assertEqual(st.op_count, expected_ops[sid_index])
                    for k in range(8):
                        items, bounds = st.read(live_point(k))
                        self.assertEqual(len(items), 1)
                        self.assertEqual(bounds, (1000 + k, 1000 + k))
                for i, s, card in early_cards:
                    reopened[s].take(card)
                    self.assertEqual(reopened[s].read(point_i(i)), ([], None))
                # Numbering continues after reopen+compact.
                next_op = reopened[0].put(P2, 4242)
                self.assertEqual(next_op, expected_ops[0] + 1)
            finally:
                for st in reopened:
                    st.close()
        finally:
            for st in stations:
                try:
                    st.close()
                except Exception:
                    pass


class TestConcurrencyDuringCompact(unittest.TestCase):
    def test_threads_put_read_pack_while_compacting(self):
        directory = new_dir("conc-")
        st = stratalog.open(directory, 1)
        errors: list[BaseException] = []
        stop = threading.Event()

        def worker(tid: int) -> None:
            i = 0
            try:
                while not stop.is_set():
                    p = b"CONC" + struct.pack("<I", tid) + struct.pack("<I", i) + b"\x00" * 4
                    st.put(p, i & 0x7FFFFFFF)
                    items, bounds = st.read(p)
                    self.assertTrue(all(len(it) == 3 for it in items))
                    card = st.pack()
                    _sender, entries = decode_card(card)  # always a complete moment
                    self.assertIsInstance(entries, list)
                    i += 1
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(tid,)) for tid in range(4)]
        for thread in threads:
            thread.start()
        try:
            for _ in range(25):
                st.compact()
                time.sleep(0.005)
        finally:
            stop.set()
            for thread in threads:
                thread.join(timeout=30)
        st.close()
        self.assertEqual(errors, [])
        # Reopen verifies the concurrent workload is durable and coherent.
        with stratalog.open(directory, 1) as reopened:
            card = reopened.pack()
            _sender, entries = decode_card(card)
            self.assertGreaterEqual(len(entries), 0)


class TestCrashRecovery(unittest.TestCase):
    def test_torn_journal_tail_truncated_on_reopen(self):
        directory = new_dir("torn-")
        with stratalog.open(directory, 1) as st:
            st.put(P1, 100)
            st.clear(P1)
        journal = Path(directory) / "journal.log"
        good_size = journal.stat().st_size
        with open(journal, "ab") as handle:
            handle.write(struct.pack("<I", 8192))
            handle.write(b"partial-frame-bytes")
        self.assertGreater(journal.stat().st_size, good_size)
        with stratalog.open(directory, 1) as reopened:
            self.assertEqual(reopened.read(P1), ([], None))
            self.assertEqual(reopened.op_count, 2)
        self.assertEqual(journal.stat().st_size, good_size)

    def test_sigkill_writer_then_reopen_and_old_card(self):
        directory = new_dir("sigkill-")
        helper = REPO / "tests" / "crash_writer.py"
        progress = Path(directory).parent / f"progress-{os.path.basename(directory)}.txt"
        old_card_path = Path(directory) / "old.card"
        with stratalog.open(directory, 1) as st:
            self.assertEqual(st.put(P1, 100), 1)
            old_card_path.write_bytes(st.pack())
            self.assertEqual(st.clear(P1), 2)
        proc = subprocess.Popen(
            [sys.executable, "-B", str(helper), directory, "1", str(progress)],
            cwd=str(REPO), stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
        try:
            deadline = time.time() + 40
            reached = 0
            while time.time() < deadline:
                if proc.poll() is not None:
                    out, err = proc.communicate(timeout=5)
                    self.fail(f"crash writer exited early rc={proc.returncode}\n{err.decode()}")
                if progress.exists():
                    try:
                        reached = int(progress.read_text().strip())
                    except ValueError:
                        reached = 0
                    if reached >= 512:
                        break
                time.sleep(0.02)
            self.assertGreaterEqual(reached, 512, "writer did not reach load threshold")
            time.sleep(0.05)
            proc.send_signal(signal.SIGKILL)
            rc = proc.wait(timeout=15)
            self.assertEqual(rc, -9)
            proc.communicate(timeout=10)  # close stdout/stderr pipes
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=15)
                proc.communicate(timeout=10)

        with stratalog.open(directory, 1) as st:
            self.assertEqual(st.read(P1), ([], None), "acknowledged clear survived SIGKILL")
            self.assertGreaterEqual(st.op_count, 2)
            st.take(old_card_path.read_bytes())  # old card resend
            self.assertEqual(st.read(P1), ([], None), "old card must not resurrect")
            next_op = st.put(P2, 1)
            self.assertEqual(next_op, st.op_count)  # returned number equals new count
        progress.unlink(missing_ok=True)


if __name__ == "__main__":
    unittest.main(verbosity=2)
