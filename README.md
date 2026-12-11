# stratalog

地质队测点岩层界线交换库。三个站（A/B/C，站号 1/2/3）各自打开独立目录，
通过二进制交换卡同步解释；已撤清的解释不会被旧卡带回，断联期间独立作出的
解释始终保留。

仅使用 Python 3.11 标准库，无第三方依赖。

## 运行入口（仓库根目录）

```bash
# 核验：完整 unittest 回归（含 32768 测点规模、4096 字节卡上限、
# 压实后 1 MiB 目录上限、并发压实、SIGKILL 半写强停恢复）
python3 -B -m unittest discover -s tests -p 'test_*.py' -v

# 演示：子进程实演 A/B/C 交错与半写强停，打印三个时刻的实读解释和上下限，
# 任何核验不符以非零状态退出
python3 -B -m stratalog_demo
```

运行清单见 `.pointwise-runtime.json`（v1 / cli）。演示数据落在
`.stratalog-demo-data/`，测试重负载数据落在 `.test-data/`（均已 gitignore；
可用 `STRALOG_DEMO_DATA` / `STRALOG_TEST_DIR` 改路径）。

## API

```python
import stratalog

a = stratalog.open("data/A", 1)   # 目录不存在则创建；重开续用
b = stratalog.open("data/B", 2)    # 也接受 "A"/"B"/"C"、"甲"/"乙"/"丙"
c = stratalog.open("data/C", 3)

point = bytes(16)                    # 测点：恰好 16 字节 bytes
op = a.put(point, 120)              # 改判，mm 为有符号 int32 毫米；返回本站连续作业号
op = a.clear(point)                  # 撤清；空点撤清也占一个作业号，返回新作业号

items, bounds = a.read(point)
# items = [(站号, 作业号, 毫米), ...]，按 (站号, 作业号) 升序；
# bounds = (最小深度, 最大深度)；空点返回 ([], None)。
# 深度相同但相互独立的两项解释会分别列出。

card = a.pack()                     # 调用期间同一时刻的完整本站交换卡 bytes
a.take(card)                        # 整卡并入，返回 None
# 截短/损坏的卡抛 ValueError，且库保持原样（先完整解析，再落盘合并）。

a.compact()                         # 静置压实：快照 + 日志换页，期间其他线程可读写/出卡
a.close()
```

`stratalog.open(directory, station)` 对同一目录以不同站号重开时抛
`ValueError`。句柄支持 `with`。

## 语义要点

- 每个 `put`/`clear` 是本站一个连续编号的作业（全站所有测点共用从 1 起的
  连续号）。作业执行时，它取代本站当时对该点可见的全部同点解释；被取代的
  版本 ID 集合随作业帧持久化。
- 卡片是本站**当前有效解释的完整快照**（含他站并入且仍有效的项），带 magic、
  版本、计数和 CRC32；因此规模负载下（32768 个测点写入再撤清、全库至多 8 项
  有效）卡片仍只有数百字节（≤ 4096）。
- 合并是解释版本的并集；本地撤清/改判扫掠出的墓碑集合负责过滤。旧卡可重送、
  乱序或经第三站转交：已撤清项不会复活，未被当时作业取代的独立解释保留。
- 典型交错（题设例）：A 写 100 送 B、C；B、C 各自改为 110、120；A 只收 B 卡
  后撤清，再收 C 卡与旧 B 卡，最终 A 只读得 `[(3, 1, 120)]`、`(120, 120)`。

## 持久化与崩溃

每个站目录包含：

- `station.meta`：站号身份（原子写 + CRC），不符即 ValueError；
- `journal.log`：追加式 WAL，帧为 `u32 长度 | 类型 | 体 | u32 CRC32`，
  每个已回执作业/已确认收卡都 fsync；重开时扫描稳定前缀并截去残尾；
- `snapshot.bin`：`compact()` 生成的 zlib 压缩、CRC 校验的压实快照
  （只保留有效项与逐点墓碑），经 `snapshot.tmp` + 原子 rename 提交；
  随后把日志换为快照切点之后的后缀。帧记录携带显式取代集合，快照与日志
  重放幂等，崩溃在压实换页任意窗口都可恢复。

强停（SIGKILL）/只落稳前缀后重开：全部已回执作业与已确认收卡结果保留，
至多另见完整的未回执末次作业；旧卡重送后撤清仍有效。

## 目录结构

```
stratalog/
  __init__.py   # 公开入口 stratalog.open
  _core.py      # Station：编号、读点、卡片合并、压实、恢复、线程锁
  _wire.py      # 卡片 / WAL 帧 / meta / 快照的严格二进制编解码
stratalog_demo.py        # python3 -m stratalog_demo（含子进程 worker）
tests/
  test_stratalog.py      # unittest 回归
  crash_writer.py        # SIGKILL 测试用高频写入子进程
.pointwise-runtime.json  # Pointwise v1 cli 运行清单
```
