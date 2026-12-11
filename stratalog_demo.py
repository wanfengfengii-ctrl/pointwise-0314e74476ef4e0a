#!/usr/bin/env python3
"""stratalog live demonstration and fault-injection entry point.

Run from the repository root::

    python3 -B -m stratalog_demo

The demo uses real on-disk station directories and drives every station action
through fresh ``python3 -m stratalog_demo _worker ...`` subprocesses (cards are
exchanged as real files).  It enacts:

1. The exact A/B/C interleaving from the specification (A writes 100 and sends
   the card to B and C; B and C independently change to 110/120; A takes only
   B's card, clears, then takes C's card and the old B card again) and checks
   that A finally reads only C's operation #1 at 120 mm, bounds (120, 120).
2. A half-write hard stop (SIGKILL of a busy writer plus a deterministic torn
   journal tail and a killed compaction page write), then reopen of the same
   directory and resend of the old card.  The actual read items and bounds are
   printed at the pause/stop moment, after reopen and after old-card resend.

Any mismatch makes the process exit non-zero.

The ``_worker`` subcommands are internal helpers used by the orchestrator.
"""

from __future__ import annotations

import json
import os
import shutil
import signal
import struct
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import stratalog

REPO = Path(__file__).resolve().parent
DEFAULT_DATA = REPO / ".stratalog-demo-data"

# Exactly 16-byte measurement points, expressed as hex for safe transport.
P_INTERLEAVE = bytes.fromhex("00112233445566778899aabbccddeeff")
P_FOCAL = bytes.fromhex("b2" * 16)   # the withdrawn line in the crash act
P_PEER = bytes.fromhex("c3" * 16)     # an independently confirmed peer item
P_NEW = bytes.fromhex("d4" * 16)      # used for sequence-continuity check


class DemoFailure(Exception):
    pass


def crash_point(i: int) -> bytes:
    """Deterministic 16-byte point for crash-loop workload."""
    return b"CRSH" + struct.pack("<I", i & 0xFFFFFFFF) + b"\x00" * 8


def emit(payload: dict[str, Any]) -> None:
    print(json.dumps(payload, separators=(",", ":"), ensure_ascii=False))


# ---------------------------------------------------------------------------
# Worker side (runs inside spawned subprocesses)
# ---------------------------------------------------------------------------

def worker_init(args: list[str]) -> None:
    directory, station = args[0], int(args[1])
    handle = stratalog.open(directory, station)
    handle.close()
    emit({"ok": True, "dir": directory, "station": station})


def _open_worker(args: list[str], with_card_out: bool = False):
    directory, station, point_hex, mm_text = args[0], int(args[1]), args[2], args[3]
    card_out = args[4] if with_card_out and len(args) > 4 else None
    point = bytes.fromhex(point_hex)
    mm = int(mm_text)
    handle = stratalog.open(directory, station)
    return handle, point, mm, card_out


def worker_put(args: list[str]) -> None:
    handle, point, mm, card_out = _open_worker(args, with_card_out=True)
    try:
        op = handle.put(point, mm)
        card_len = None
        if card_out:
            card = handle.pack()
            Path(card_out).write_bytes(card)
            card_len = len(card)
    finally:
        handle.close()
    emit({"op": op, "card_len": card_len})


def worker_clear(args: list[str]) -> None:
    directory, station, point_hex = args[0], int(args[1]), args[2]
    card_out = args[3] if len(args) > 3 else None
    point = bytes.fromhex(point_hex)
    handle = stratalog.open(directory, station)
    try:
        op = handle.clear(point)
        card_len = None
        if card_out:
            card = handle.pack()
            Path(card_out).write_bytes(card)
            card_len = len(card)
    finally:
        handle.close()
    emit({"op": op, "card_len": card_len})


def worker_take(args: list[str]) -> None:
    directory, station, card_path = args[0], int(args[1]), args[2]
    card = Path(card_path).read_bytes()
    handle = stratalog.open(directory, station)
    try:
        result = handle.take(card)
    finally:
        handle.close()
    if result is not None:  # pragma: no cover - contract says None
        raise DemoFailure("take must return None")
    emit({"ok": True, "card_len": len(card)})


def worker_read(args: list[str]) -> None:
    directory, station, point_hex = args[0], int(args[1]), args[2]
    point = bytes.fromhex(point_hex)
    handle = stratalog.open(directory, station)
    try:
        items, bounds = handle.read(point)
    finally:
        handle.close()
    emit({"items": items, "bounds": bounds})


def worker_state(args: list[str]) -> None:
    directory, station = args[0], int(args[1])
    point_hexes = args[2:]
    handle = stratalog.open(directory, station)
    try:
        reads = {}
        for hex_value in point_hexes:
            items, bounds = handle.read(bytes.fromhex(hex_value))
            reads[hex_value] = {"items": items, "bounds": bounds}
        info = {"op_count": handle.op_count, "reads": reads}
    finally:
        handle.close()
    emit(info)


def worker_compact(args: list[str]) -> None:
    directory, station = args[0], int(args[1])
    handle = stratalog.open(directory, station)
    try:
        handle.compact()
    finally:
        handle.close()
    emit({"ok": True})


def worker_inject_torn(args: list[str]) -> None:
    """Append a deliberately partial journal frame (simulates a half write)."""
    directory = args[0]
    journal = Path(directory) / "journal.log"
    partial_body = b"STRATALOG-TORN-PARTIAL"
    with open(journal, "ab") as handle:
        handle.write(struct.pack("<I", 4096))  # declared head length
        handle.write(partial_body)             # only a prefix lands
        handle.flush()
        os.fsync(handle.fileno())
    emit({"injected": True, "tail_bytes": 4 + len(partial_body)})


def worker_crash_loop(args: list[str]) -> None:
    directory, station_text, count_text, progress_path, checkpoint_path = args[:5]
    count = int(count_text)
    focal = bytes.fromhex(os.environ["STRALOG_FOCAL_HEX"])
    handle = stratalog.open(directory, int(station_text))
    try:
        for i in range(count):
            point = crash_point(i)
            handle.put(point, 1000 + (i % 90000))
            if i % 2 == 0:
                handle.clear(point)
            if (i + 1) % 64 == 0:
                Path(progress_path).write_text(str(i + 1), encoding="ascii")
                items, bounds = handle.read(focal)
                Path(checkpoint_path).write_text(
                    json.dumps({"i": i + 1, "items": items, "bounds": bounds}),
                    encoding="utf-8",
                )
    finally:
        handle.close()
    emit({"done": True, "count": count})


WORKERS = {
    "init": worker_init,
    "put": worker_put,
    "clear": worker_clear,
    "take": worker_take,
    "read": worker_read,
    "state": worker_state,
    "compact": worker_compact,
    "inject-torn": worker_inject_torn,
    "crash-loop": worker_crash_loop,
}


def worker_main(argv: list[str]) -> int:
    if not argv or argv[0] not in WORKERS:
        print(f"unknown worker: {argv}", file=sys.stderr)
        return 2
    try:
        WORKERS[argv[0]](argv[1:])
    except Exception as exc:  # noqa: BLE001 - reported to orchestrator
        import traceback

        traceback.print_exc()
        print(f"WORKER_ERROR {argv[0]}: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2
    return 0


# ---------------------------------------------------------------------------
# Orchestrator side
# ---------------------------------------------------------------------------

def run_worker(name: str, *args: Any, env: dict[str, str] | None = None,
               timeout: int = 240) -> dict[str, Any]:
    command = [sys.executable, "-B", "-m", "stratalog_demo", "_worker", name,
               *[str(arg) for arg in args]]
    child_env = os.environ.copy()
    if env:
        child_env.update({key: str(value) for key, value in env.items()})
    proc = subprocess.run(
        command, cwd=str(REPO), env=child_env,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=timeout,
    )
    if proc.returncode != 0:
        print(f"  [worker {name}] command failed rc={proc.returncode}")
        print(proc.stdout)
        print(proc.stderr, file=sys.stderr)
        raise DemoFailure(f"worker {name} exited with {proc.returncode}")
    lines = [line for line in proc.stdout.splitlines() if line.strip()]
    if not lines:
        raise DemoFailure(f"worker {name} returned no JSON")
    try:
        return json.loads(lines[-1])
    except json.JSONDecodeError as exc:
        raise DemoFailure(f"worker {name} returned bad JSON: {lines[-1]!r}") from exc


def spawn_worker(name: str, *args: Any, env: dict[str, str] | None = None,
                 log_path: Path) -> tuple[subprocess.Popen, Any]:
    command = [sys.executable, "-B", "-m", "stratalog_demo", "_worker", name,
               *[str(arg) for arg in args]]
    child_env = os.environ.copy()
    if env:
        child_env.update({key: str(value) for key, value in env.items()})
    log_handle = open(log_path, "wb")
    proc = subprocess.Popen(
        command, cwd=str(REPO), env=child_env,
        stdout=log_handle, stderr=subprocess.STDOUT,
    )
    return proc, log_handle


def check(condition: bool, message: str) -> None:
    if not condition:
        raise DemoFailure(message)
    print(f"  CHECK ok: {message}")


def format_read(result: dict[str, Any]) -> str:
    return (
        f"items={json.dumps(result.get('items'), ensure_ascii=False)} "
        f"bounds={json.dumps(result.get('bounds'), ensure_ascii=False)}"
    )


def dir_logical_size(directory: Path) -> int:
    total = 0
    for root, _dirs, files in os.walk(directory):
        for name in files:
            total += os.path.getsize(os.path.join(root, name))
    return total


def act_interleaving(data: Path, cards: Path) -> None:
    print("\n=== 场景一：A/B/C 交错交换（子进程 + 真实卡片文件） ===")
    a_dir, b_dir, c_dir = data / "abc" / "A", data / "abc" / "B", data / "abc" / "C"
    for directory, station in ((a_dir, 1), (b_dir, 2), (c_dir, 3)):
        run_worker("init", directory, station)

    print("  A: put(P, 100) -> 作业号 1，打包 K_A0 送 B、C")
    result = run_worker("put", a_dir, 1, P_INTERLEAVE.hex(), 100, cards / "K_A0.card")
    check(result["op"] == 1, f"A 的首次改判返回作业号 1（实际 {result['op']}）")

    print("  B: 收 K_A0 后改为 110（B 的第 1 号作业），打包 K_B1")
    run_worker("take", b_dir, 2, cards / "K_A0.card")
    result = run_worker("put", b_dir, 2, P_INTERLEAVE.hex(), 110, cards / "K_B1.card")
    check(result["op"] == 1, f"B 的首次作业号为 1（实际 {result['op']}）")
    b_read = run_worker("read", b_dir, 2, P_INTERLEAVE.hex())
    check(b_read["items"] == [[2, 1, 110]] and b_read["bounds"] == [110, 110],
          f"B 改判后只读到自己的 110：{format_read(b_read)}")

    print("  C: 收 K_A0 后独立改为 120（C 的第 1 号作业），打包 K_C1")
    run_worker("take", c_dir, 3, cards / "K_A0.card")
    result = run_worker("put", c_dir, 3, P_INTERLEAVE.hex(), 120, cards / "K_C1.card")
    check(result["op"] == 1, f"C 的首次作业号为 1（实际 {result['op']}）")
    c_read = run_worker("read", c_dir, 3, P_INTERLEAVE.hex())
    check(c_read["items"] == [[3, 1, 120]] and c_read["bounds"] == [120, 120],
          f"C 改判后只读到自己的 120：{format_read(c_read)}")

    print("  A: 只收 B 卡 K_B1，撤清 P（A 的第 2 号作业）")
    run_worker("take", a_dir, 1, cards / "K_B1.card")
    before_clear = run_worker("read", a_dir, 1, P_INTERLEAVE.hex())
    print(f"    A 收 B 卡后、撤清前实读：{format_read(before_clear)}")
    check(
        before_clear["items"] == [[1, 1, 100], [2, 1, 110]]
        and before_clear["bounds"] == [100, 110],
        "A 撤清前可见 A#1=100 与 B#1=110",
    )
    result = run_worker("clear", a_dir, 1, P_INTERLEAVE.hex())
    check(result["op"] == 2, f"A 撤清返回连续作业号 2（实际 {result['op']}）")
    after_clear = run_worker("read", a_dir, 1, P_INTERLEAVE.hex())
    check(after_clear["items"] == [] and after_clear["bounds"] is None,
          f"A 撤清后该点为空：{format_read(after_clear)}")

    print("  A: 再收 C 卡 K_C1，并重送旧 B 卡 K_B1 与旧 A 卡 K_A0")
    run_worker("take", a_dir, 1, cards / "K_C1.card")
    run_worker("take", a_dir, 1, cards / "K_B1.card")
    run_worker("take", a_dir, 1, cards / "K_A0.card")
    final = run_worker("read", a_dir, 1, P_INTERLEAVE.hex())
    print(f"    A 最终实读：{format_read(final)}")
    check(
        final["items"] == [[3, 1, 120]] and final["bounds"] == [120, 120],
        f"最终只保留 C 的第 1 号作业 120，上下限均为 120（实际 {format_read(final)}）",
    )


def act_crash(data: Path, cards: Path) -> None:
    print("\n=== 场景二：半写强停、重开与旧卡重送（真实子进程 SIGKILL） ===")
    crash_root = data / "crash"
    c_dir = crash_root / "S"
    peer_dir = crash_root / "peer"
    progress_path = crash_root / "progress.txt"
    checkpoint_path = crash_root / "checkpoint.json"
    log_path = data / "logs" / "crash-loop.log"
    for path in (progress_path, checkpoint_path):
        try:
            path.unlink()
        except FileNotFoundError:
            pass

    run_worker("init", c_dir, 1)
    run_worker("init", peer_dir, 2)

    print("  准备已回执状态：乙站(2) 写 Q=777 出卡；甲站(1) 写 P0=100 出旧卡，随后撤清 P0，"
          "并确认收卡 Q")
    run_worker("put", peer_dir, 2, P_PEER.hex(), 777, cards / "Q.card")
    result = run_worker("put", c_dir, 1, P_FOCAL.hex(), 100, cards / "old_P0.card")
    check(result["op"] == 1, "崩溃前 P0 写入为第 1 号作业")
    result = run_worker("clear", c_dir, 1, P_FOCAL.hex())
    check(result["op"] == 2, "崩溃前 P0 撤清为第 2 号作业（空点/有值均连续编号）")
    run_worker("take", c_dir, 1, cards / "Q.card")
    baseline = run_worker("read", c_dir, 1, P_FOCAL.hex())
    check(baseline["items"] == [] and baseline["bounds"] is None,
          f"强停前 P0 已撤清：{format_read(baseline)}")

    print("  启动高频写入子进程（20000 轮 put/clear），到达进度阈值后 SIGKILL 强停……")
    writer, log_handle = spawn_worker(
        "crash-loop", c_dir, 1, 20000, progress_path, checkpoint_path,
        env={"STRALOG_FOCAL_HEX": P_FOCAL.hex()}, log_path=log_path,
    )
    last_i = 0
    deadline = time.time() + 40
    killed = False
    while time.time() < deadline:
        if writer.poll() is not None:
            log_handle.close()
            raise DemoFailure(
                f"写入子进程在强停前退出 rc={writer.returncode}，日志见 {log_path}"
            )
        if progress_path.exists():
            try:
                last_i = int(progress_path.read_text(encoding="ascii").strip())
            except ValueError:
                last_i = 0
            if last_i >= 512:
                break
        time.sleep(0.02)
    else:
        log_handle.close()
        writer.kill()
        raise DemoFailure("等待写入进度超时")
    time.sleep(0.05)
    writer.send_signal(signal.SIGKILL)
    kill_rc = writer.wait(timeout=15)
    log_handle.close()
    journal_at_death = (c_dir / "journal.log").stat().st_size if (c_dir / "journal.log").exists() else 0
    print(f"  ① 暂停/强停时刻：SIGKILL 子进程 rc={kill_rc}（-9 表示被强杀），"
          f"最后进度 i≈{last_i}，journal.log={journal_at_death} 字节")
    checkpoint: dict[str, Any] = {"items": None, "bounds": None}
    if checkpoint_path.exists():
        checkpoint = json.loads(checkpoint_path.read_text(encoding="utf-8"))
    print(f"     写入进程在最后一个检查点对 P0 的实读：{format_read(checkpoint)}")
    check(kill_rc == -9, f"写入进程确由 SIGKILL 终止（rc={kill_rc}）")
    check(checkpoint.get("items") == [] and checkpoint.get("bounds") is None,
          "强停前最后一刻 P0 的撤清状态仍在写入进程视图中")

    print("  重开同一目录（新子进程，打开即恢复落稳前缀、截去残尾）……")
    state1 = run_worker("state", c_dir, 1, P_FOCAL.hex(), P_PEER.hex())
    print(f"  ② 重开后实读：P0 {format_read(state1['reads'][P_FOCAL.hex()])}")
    print(f"              Q  {format_read(state1['reads'][P_PEER.hex()])}；"
          f"恢复后本站作业计数 op_count={state1['op_count']}")
    check(
        state1["reads"][P_FOCAL.hex()]["items"] == []
        and state1["reads"][P_FOCAL.hex()]["bounds"] is None,
        "重开后已回执的 P0 撤清仍然有效",
    )
    check(
        state1["reads"][P_PEER.hex()]["items"] == [[2, 1, 777]]
        and state1["reads"][P_PEER.hex()]["bounds"] == [777, 777],
        "重开后已确认收卡的 Q=(2,1,777) 结果保留",
    )
    op_after_crash = state1["op_count"]
    check(op_after_crash >= 2, f"崩溃循环中完整落稳的作业帧已重放（op_count={op_after_crash}）")
    journal_after_reopen = (c_dir / "journal.log").stat().st_size
    print(f"     journal 恢复后长度 {journal_after_reopen} 字节（强停时 {journal_at_death} 字节，"
          f"残尾已截断）")

    print("  注入一个确定性半写残帧（声明 4096 字节帧体，仅写入 22 字节前缀）后再次重开……")
    size_before_torn = (c_dir / "journal.log").stat().st_size
    torn_info = run_worker("inject-torn", c_dir)
    size_after_inject = (c_dir / "journal.log").stat().st_size
    state_torn = run_worker("state", c_dir, 1, P_FOCAL.hex(), P_PEER.hex())
    size_after_torn_recover = (c_dir / "journal.log").stat().st_size
    print(f"     注入 {torn_info['tail_bytes']} 字节残帧后 {size_after_inject} 字节；"
          f"重开恢复后 {size_after_torn_recover} 字节"
          f"（截去 {size_after_inject - size_after_torn_recover} 字节残帧）")
    check(size_after_torn_recover == size_before_torn,
          "半写残帧被截除，日志回到上一个完整帧边界")
    check(
        state_torn["reads"][P_FOCAL.hex()]["items"] == []
        and state_torn["reads"][P_PEER.hex()]["items"] == [[2, 1, 777]],
        "残帧恢复后业务状态不变",
    )

    print("  重送崩溃前打包的旧卡 old_P0.card（内含已撤清的 A#1=100）……")
    run_worker("take", c_dir, 1, cards / "old_P0.card")
    resend = run_worker("read", c_dir, 1, P_FOCAL.hex())
    print(f"  ③ 重送旧卡后实读：P0 {format_read(resend)}")
    check(resend["items"] == [] and resend["bounds"] is None,
          "旧卡重送没有复活已撤清的 P0（撤回仍然有效）")

    print("  校验作业号连续：崩溃恢复后新写 P_NEW=5 的作业号应为 op_count+1……")
    put_new = run_worker("put", c_dir, 1, P_NEW.hex(), 5)
    check(put_new["op"] == op_after_crash + 1,
          f"重开后续号正确：新作业号 {put_new['op']} == {op_after_crash}+1")

    print("  压实写页强停：以分块延迟运行 compact()，在 snapshot.tmp 搬写途中 SIGKILL……")
    slow_log = data / "logs" / "compact-slow.log"
    compact_proc, compact_log = spawn_worker(
        "compact", c_dir, 1, env={
            "STRALOG_COMPACT_CHUNK_DELAY_MS": "300",
            "STRALOG_COMPACT_CHUNK_BYTES": "2048",
        }, log_path=slow_log,
    )
    tmp_snapshot = c_dir / "snapshot.tmp"
    saw_partial = False
    deadline = time.time() + 20
    while time.time() < deadline:
        if tmp_snapshot.exists() and tmp_snapshot.stat().st_size > 0:
            saw_partial = True
            break
        if compact_proc.poll() is not None:
            break
        time.sleep(0.005)
    partial_size = tmp_snapshot.stat().st_size if tmp_snapshot.exists() else 0
    if compact_proc.poll() is None:
        # Kill immediately while the chunk writer is paused between pages.
        compact_proc.send_signal(signal.SIGKILL)
        compact_rc = compact_proc.wait(timeout=15)
    else:
        compact_rc = compact_proc.returncode
    compact_log.close()
    print(f"     压实子进程终止 rc={compact_rc}（-9=SIGKILL），强停时 snapshot.tmp 已落 "
          f"{partial_size} 字节（saw_partial={saw_partial}）")
    check(saw_partial and compact_rc == -9,
          f"压实搬写途中被 SIGKILL（rc={compact_rc}，残页 {partial_size} 字节）")

    state_compact_crash = run_worker("state", c_dir, 1, P_FOCAL.hex(), P_PEER.hex())
    print(f"     压实半写后重开：P0 {format_read(state_compact_crash['reads'][P_FOCAL.hex()])}；"
          f"Q {format_read(state_compact_crash['reads'][P_PEER.hex()])}")
    check(
        state_compact_crash["reads"][P_FOCAL.hex()]["items"] == []
        and state_compact_crash["reads"][P_PEER.hex()]["items"] == [[2, 1, 777]],
        "压实写页强停后重开，已回执与已收卡结果全部保留",
    )

    print("  正常 compact() 压实并关闭，再重开、再次重送旧卡……")
    run_worker("compact", c_dir, 1)
    total = dir_logical_size(c_dir)
    print(f"     压实后目录全部普通文件逻辑长度合计 = {total} 字节（预算 1 MiB = 1048576）")
    check(total <= 1024 * 1024, f"崩溃负载目录压实后 {total} <= 1048576 字节")
    state_after_compact = run_worker("state", c_dir, 1, P_FOCAL.hex(), P_PEER.hex())
    check(
        state_after_compact["reads"][P_FOCAL.hex()]["items"] == []
        and state_after_compact["reads"][P_PEER.hex()]["items"] == [[2, 1, 777]],
        "压实+重开后状态正确",
    )
    run_worker("take", c_dir, 1, cards / "old_P0.card")
    resend_after_compact = run_worker("read", c_dir, 1, P_FOCAL.hex())
    check(resend_after_compact["items"] == [] and resend_after_compact["bounds"] is None,
          "压实重开后重送旧卡，已撤清项仍不复活")


def run_demo() -> None:
    data = Path(os.environ.get("STRALOG_DEMO_DATA", str(DEFAULT_DATA)))
    if data.exists():
        shutil.rmtree(data)
    (data / "cards").mkdir(parents=True)
    (data / "logs").mkdir(parents=True)
    print("=" * 72)
    print("stratalog 实演：岩层界线交换卡 / 撤清防复活 / 半写强停恢复")
    print(f"仓库根目录(cwd) = {REPO}")
    print(f"实际数据目录     = {data}")
    print("=" * 72)
    act_interleaving(data, data / "cards")
    act_crash(data, data / "cards")
    print("\n" + "=" * 72)
    print("DEMO OK：交错结果、三个时刻实读、强停恢复与旧卡防复活全部核验通过。")
    print("=" * 72)


def main(argv: list[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    if argv and argv[0] == "_worker":
        return worker_main(argv[1:])
    try:
        run_demo()
    except DemoFailure as exc:
        print(f"\n[DEMO FAIL] {exc}", file=sys.stderr)
        return 1
    except Exception as exc:  # noqa: BLE001
        import traceback

        traceback.print_exc()
        print(f"\n[DEMO ERROR] {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
