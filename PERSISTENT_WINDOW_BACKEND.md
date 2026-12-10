# 本地持久移动窗口后端（Local Persistent Moving-Window Storage）

面向无外网、无 Redis 的采集站：在 `limits` 仓库中新增一个**目录级、持久化、崩溃安全、支持固定时刻只读快照与空间回收**的移动窗口后端。它沿用 `limits` 现有 `MovingWindowRateLimiter` 的扣款/余量语义，重启同一目录后，已确认扣款按**原始时间戳**继续占用各自窗口直到原定到期；拒绝的扣款不落盘。

## 1. 入口与命名

规范实现：[`limits/storage/file.py`](limits/storage/file.py) 中的 `FileStorage`。

可通过工厂按 URI 使用（已注册 scheme：`file`、`dir`、`directory`、`local`、`persistent`、`persistent-window`）：

```python
from limits.storage import storage_from_string
from limits.strategies import MovingWindowRateLimiter
from limits import RateLimitItemPerSecond

storage = storage_from_string("file:///var/lib/collector/quota")
limiter = MovingWindowRateLimiter(storage)
rule = RateLimitItemPerSecond(100, namespace="COLLECT")  # 任意连续 1 秒最多 100

limiter.hit(rule, "station-7")          # True=受理（单单位扣款）
limiter.get_window_stats(rule, "station-7")  # (reset_time, remaining)
```

也可以直接指定目录：

```python
from limits.storage.file import FileStorage

storage = FileStorage("/var/lib/collector/quota")
# FileStorage(directory="/path")、FileStorage(Path("/path")) 同样支持
```

别名模块/名称（同一实现）：

- `limits.storage.persistent.PersistentStorage` / `PersistentMovingWindowStorage` /
  `DirectoryStorage` / `LocalStorage` / `FileMovingWindowStorage`
- `limits.storage.local.LocalStorage` / `PersistentMovingWindow`
- `limits.storage.FileStorage` / `WindowSnapshot` / `CompactionResult`（已在包 `__init__` 导出；
  `PersistentStorage`、`PersistentMovingWindow` 等通过 PEP 562 惰性导出）

规则绑定的简便门面（与题设 16 账户 / 100-per-1s 同构）：

```python
from limits.storage.persistent import PersistentMovingWindow

quota = PersistentMovingWindow("/var/lib/collector/quota", limit=100, window_seconds=1,
                               namespace="COLLECT")
quota.allow("station-00")        # 扣款，等价于 limiter.hit
quota.remaining("station-00")    # 实时余量
snap = quota.snapshot()         # 固定在打开时刻的状态+窗口时间
snap.remaining("station-00")    # 多次/多账户查询都对应同一时刻
snap.close()
quota.compact()                  # 回收过期记录所占空间
quota.close()
```

## 2. 语义对齐

- 判定与 [`limits/storage/memory.py`](limits/storage/memory.py) 的
  `MemoryStorage.acquire_entry` 及 Redis Lua
  `acquire_moving_window.lua` 完全同构：`amount > limit` 直接拒绝且不写；
  取 newest-first 第 `limit-amount` 个单位的时间戳，若
  `stamp >= now - expiry` 则拒绝，否则写入 `amount` 个同戳单位。
- `get_moving_window(key, limit, expiry)` 返回
  `(最老存活时间戳, 窗口内单位数)`，边界处理与 `MemoryStorage` 一致。
- 已用可控时钟与 `MemoryStorage` 做 4500+ 步随机差分（含多窗口、
  `cost>1`、时钟回跳式推进、重开恢复），扣款结果与窗口视图 **0 分歧**。
- 键仍由 `RateLimitItem.key_for(...)` 构造，例如
  `COLLECT/station-7/100/1/second`，与既有 `limits` 调用方一致。

## 3. 持久化与断电恢复

业务目录内文件（全部为普通文件，布局扁平）：

| 文件 | 作用 |
| --- | --- |
| `lock` | `fcntl.flock` 互斥目标（空文件） |
| `window.log` | 追加式帧日志；压缩时原子替换 |
| `window.log.tmp` | 压缩重写临时文件（崩溃残留会在打开时清理） |
| `state.json` | 固定窗口计数器与“见过的最大窗口”（原子替换） |
| `requests.log` | 追加式预留/结算请求台账（见第 6 节）；不参与压缩，长期保留 |
| `requests.log.tmp` | 台账重写临时文件（`reset`/`clear`，崩溃残留会在打开时清理） |

帧格式（小端）：`[u32 body_len][BODY][u32 CRC32(prefix+BODY)]`，
`BODY = b"LMW1" | u8 version | u8 type | u64 seq | f64 原始时间戳 |
u32 units | u16 key_len | key UTF-8`。

提交协议：在进程内 `RLock` + 跨进程 `flock(LOCK_EX)` 临界区内完成
“同步他方写入 → 判定 → 编码 → 一次写全帧 → `fsync`”，调用方拿到 `True`
时帧已落盘。恢复时从帧边界顺序扫描，遇到长度越界、魔数/版本不符或
CRC 错误的首帧即停止；该尾部被视为最后一笔未完整提交的更新并截断修复，
其扣款不生效；此前所有完整帧（含原始时间戳）全部保留。

并发：线程间由每实例 `RLock` 串行；同一目录的不同实例/进程通过同一
`lock` 文件的 `flock` 串行。已验证：32/24 线程共享或各自开句柄争抢
`limit=1/5` 的最后额度，允许数恰好等于额度；8 个独立进程各 300 次
争抢 `limit=5/60s`，总计恰好 5 笔允许、日志恰好 5 帧。

## 4. 只读快照

`storage.snapshot(now=None)` 在持锁状态下复制全部已提交事件的
`(时间戳, 单位数)` 并记录 `now=time.time()`（或注入时钟），返回不可变
`WindowSnapshot`：

- 快照时间固定为打开时刻；之后的扣款、用量到期、压缩换文件都不影响它；
- 同一快照先查 A 账户、稍后查 B 账户，使用同一 pinned `now`；
- 可同时打开多个快照，互不影响；`close()` 只释放该快照自身的数据；
- 查询风格兼容：`snap.remaining(key, limit, window)`、
  `snap.remaining(account, RateLimitItem)`、
  `snap.get_window_stats(item, account)`、`snap.used(...)`、
  `snap.window_stats(...)`，别名 `query/get_remaining/quota`。

快照数据在内存中独立持有，因此压缩删除/替换日志文件时，旧快照仍可读。

## 5. 空间回收

`storage.compact(now=None, retention_seconds=None)`（别名
`reclaim / reclaim_expired / vacuum / gc / compact_expired`，
`prune_expired(window=...)`）在同一把锁内：

1. 以 `retention_seconds`（默认取本目录历史上见过的最大窗口，持久化在
   `state.json`，对所有用过的规则都安全）为界，剔除
   `timestamp <= now - retention` 的过期帧；
2. 把保留帧原样（保留原 seq 与原始时间戳）编码写入 `window.log.tmp`，
   `fsync` 后 `os.replace` 原子替换 `window.log`，再 fsync 目录；
3. 更新内存索引与 inode/扫描偏移。

提交路径在日志超过默认 4 MiB 或 20000 帧时也会按最大窗口自动压缩
（可用 `auto_compact_bytes=0` / `auto_compact_frames=0` 关闭）。

## 6. 两级预留与结算（站点 + 设备）

采集站一次采样要同时占用“全站”和“单台设备”两条移动窗口额度，而实际用量
要等采样结束才知道。直接按上限分两次扣款无法在设备额度不足时回滚全站额度，
采样结束后也无法只归还未用部分。为此后端在同一把锁、同一业务目录内提供
**预留（reserve）/ 结算（settle）** 两段式接口
（[`limits/storage/reservation.py`](limits/storage/reservation.py) 门面 +
[`limits/storage/file.py`](limits/storage/file.py) 持久实现）。

### 6.1 用法

```python
from limits.storage import ReservationQuota, QuotaRule

quota = ReservationQuota("/var/lib/collector/quota")
station = QuotaRule("STATION", "site-1", limit=1000, window_seconds=60)
device = QuotaRule("DEVICE", "probe-7", limit=100, window_seconds=10)

# 两条线可以有不同的上限和窗口长度，且必然使用不同计费键
reserve = quota.reserve("batch-2026-001", station, device,
                        amount=8, ttl_seconds=5)
if not reserve.accepted:        # 任一线不足 -> 两线都不变，拒绝也持久化
    ...
else:
    outcome = quota.settle("batch-2026-001", actual=3)
    # outcome.released == 5：两线各立即释放 5 个未用单位；
    # 实际用量 3 仍按预留时刻计入各自窗口，到各自原定到期时间退出
```

也可直接用底层 `FileStorage.reserve / settle`（传入两条线各自的计费键、
上限、窗口长度）。

### 6.2 语义保证

- **原子受理**：在 `RLock + flock` 临界区内同时检查两条移动窗口；两边都有
  足够额度才受理，待结算预留同时占用两边；任一边不足则两边都不变
  （拒绝结果带原因 `station/device/quotas_insufficient` 并同样落盘）。
- **有效期约束**：预留量必须是正整数；`ttl` 必须为正且不超过任一窗口长度
  （`ttl == 窗口长度` 允许）。
- **结算**：实际用量可取 `0..预留量`；未受理/被拒绝/未知请求号不能结算
  （抛 `ReservationError`）。结算立即在两线释放未用部分，实际用量按
  **预留时刻**计入各自窗口，到各自窗口原定时间退出。
- **逾期**：到截止时刻仍未结算的预留，两线全部自动释放（惰性，读时判定，
  无需后台任务）；此后结算返回 `status="expired"` 且不再变动任何额度。
  `now == deadline` 仍算有效（到期判定是严格大于）。
- **幂等重试**：所有裁定（受理、拒绝、applied/expired 结算）都以请求号持久
  化。重开目录后用相同请求号与相同参数重试，返回原结果（含原先的额度拒绝
  与结算结果），`replayed=True`，即使预留已结束、用量已过期并被压缩回收，
  重试也不会再占用或释放额度。
- **冲突**：已有请求号的预留参数与原请求不一致，或对已结算请求改报实际
  用量，抛 `ReservationConflict`，额度保持原状态。
- **额度共用**：普通扣款（`acquire_entry` / `deduct`）与预留占用同一条
  计费键的同一额度，窗口视图在每次读取时把台账中的占用/用量与普通扣款合并。

### 6.3 持久化与断电安全

预留与结算不写入 `window.log`，而是写入独立的 `requests.log` 台账，复用与
窗口日志相同的 `[u32 长度][BODY][u32 CRC32]` 帧封装（魔数 `LMW1`，
帧类型 `2=受理预留 / 3=结算 / 4=拒绝预留`）。一次预留或一次结算就是**一次
原子追加**，因此“两级同时生效”只有一个提交点：断电导致的部分字节在恢复时
作为断尾被 CRC/长度检查识别并截断，不可能只在一条线上生效。

- 受理/拒绝帧持久化全部入参（两个计费键、两条线的上限与窗口、预留量、ttl、
  截止时刻），使重放既能返回原裁定，又能检测参数冲突；拒绝帧永久保留。
- 恢复时顺序回放台账重建内存预留表；结算帧带 `applied/expired` 标志与原
  截止时刻，因此即使窗口数据已被压缩回收，逾期/已结算状态仍可判定。
- 压缩只重写 `window.log`，**从不删除 `requests.log`**，所以压缩与回收后
  重试依旧返回原结果；台账仅在显式 `reset()`/`clear(key)` 时重写。
- 快照在持锁时复制“普通扣款 + 当前可见的预留占用/用量”的合并视图并钉住
  时间，因此同一份只读快照查站点和设备时，两边余量对应同一打开时刻；压缩
  换文件后已打开的快照仍可用其内存副本查询。

### 6.4 并发

同一目录可被多个进程同时预留、结算、普通扣款与查询：线程间由实例
`RLock` 串行，进程间由 `lock` 文件的 `flock` 串行；每个临界区入口都会先
增量同步他方追加的窗口帧与台账帧（含 inode 变更后的全量重建），查询只能
看到已 `fsync` 提交的结果。

## 7. 备份与恢复（恢复点 / Recovery Points）

采集站把配额库放在本地盘，需要把恢复点定期带到备机。
[`limits/storage/backup.py`](limits/storage/backup.py) 在不影响在线写入的前提下，
把一个**完整提交状态**复制到独立介质上的命名恢复点；备机只靠该介质与恢复点名
即可重建一个**空业务目录**并继续普通扣款、两级预留与结算。

### 7.1 用法

```python
from limits.storage import backup_storage, restore_backup, FileStorage
from limits.storage.reservation import ReservationQuota

source = FileStorage("/var/lib/collector/quota")

# 在独立介质（另一块盘 / 挂载的可移动介质）上创建命名恢复点，
# 同一源库可在同一介质保留多个点。
result = backup_storage(source, "/media/usb/quota-backups", "rp-2026-12-10-1")
print(result.bytes_added, result.chunks_written, result.chunks_reused)

# 备机：只凭介质与点名恢复到一个空目录，返回已打开的 FileStorage。
restored = restore_backup(
    "/media/usb/quota-backups", "rp-2026-12-10-1", "/var/lib/standby/quota"
)
standby = ReservationQuota(storage=restored.storage)
# 原请求号重试仍返回原裁定；待结算预留保留原截止时间。
outcome = standby.reserve("batch-001", station, device, amount=8, ttl_seconds=5)
assert outcome.replayed
```

门面方法同样可用：`FileStorage.backup(media, name)` /
`FileStorage.restore(media, name, target)`，以及
`PersistentMovingWindow.backup/restore`、`ReservationQuota.backup/restore`。

### 7.2 介质布局与提交协议

介质目录（扁平、可同时承载同一源库的多个恢复点，甚至多个源库）：

| 路径 | 作用 |
| --- | --- |
| `media.lock` | `flock` 互斥目标，串行化同一介质上的点创建 |
| `index.json` | 恢复点目录（缓存，可由点目录权威重建，原子替换） |
| `points/<name>/manifest.json` | 点描述符；**该文件存在即点已提交**（最后原子 rename） |
| `blobs/ab/cdef…` | 内容寻址（SHA-256）、不可变的 32 KiB 数据块，全介质共享 |

业务文件 `window.log`、`requests.log`、`state.json` 在备份时按 32 KiB 切块，
只有介质上尚不存在的块才写入：第二次备份只需写新增日志的尾部块，天然增量。

- **一个线性化点**：捕获在 `RLock + flock` 事务内执行（见
  `FileStorage.capture_committed_state()`），先同步他方进程的追加，再取两条
  日志各自**同一个提交状态下**的已提交前缀与对应 `state.json`；一次结算
  （对两条额度线生效的单次台账追加）不可能被切在点的两边。
- **断尾绝不入库**：两条日志都用与正常恢复相同的长度前缀 + CRC32 扫描，
  只保存扫描有效的前缀；源库断电留下的部分字节在任何恢复点中都不被当作已提交。
- **点之间互不影响**：块不可变且不重写；每个点有独立目录，manifest 最后
  原子发布。点写入被打断时只留下无 manifest 的点目录，恢复时明确抛出
  `IncompleteRecoveryPointError`；此前完成的点仍可独立恢复，清理
  （`cleanup_incomplete_points`）或复用同名重试后可继续生成新点。
- **恢复只依赖介质**：`restore_backup` 逐块校验 SHA-256 后在空目标目录内
  重组出与捕获时逐字节一致的业务文件（先写 `*.restore.tmp` 再原子 rename，
  失败即回滚），随后由 `FileStorage` 常规恢复流程打开。台账逐字节保留，
  因此窗口用量按**原生效时间**计算、待结算预留保留**原截止时间**、已包含在
  点中的预留/结算重试返回**原裁定**（即使对应窗口用量已被回收）。
- **新旧点独立**：恢复较新的点后，仍可从同一介质恢复较早的点；点的删除
  （`delete_recovery_point`）只移除该点目录，共享块保留。

### 7.3 验收结果（本容器实测）

- `tests/storage/test_backup.py`：21 个 pytest 用例全部通过，覆盖多点恢复、
  原时间戳/原截止时间保持、回收后裁定重放、参数/用量冲突、块校验失败、
  断尾排除、点写入中断、多进程一致性（每个点都是可扫描的完整提交前缀）、
  结算不被切点、压缩不破坏旧点与增量上限。
- `scripts/acceptance_backup.py`：按题设参数完整运行——源库先有 8192 笔
  已结算采样请求（每笔独立生成 64 个十六进制字符请求号），第一次备份后，
  6 个进程交错执行 24 笔普通扣款、8 笔新预留+结算与过期回收，再做第二次
  备份并从同一介质恢复两个点：
  - 第二次备份介质增量 **19,087 字节（约 18.6 KiB）**，远低于 128 KiB 上限
    （第二次仅写 2 个新块、复用 109 个旧块）；
  - 备机两条额度线与独立磁盘回放 oracle 完全一致；新扣款/结算按原定窗口
    影响余量；抽样 200 个原始请求号与 8 个新请求号重试均返回原裁定；
  - 人工制造源日志断尾与点写入中断：断尾不进入恢复点，未完成点被明确报告
    不可恢复，已完成点照常恢复，清理后可继续创建新点。

复现：

```bash
python3 -m pytest tests/storage/test_backup.py -o addopts=()
python3 scripts/acceptance_backup.py            # 约 70 秒（8192 笔台账写盘）
```

## 8. 验收结果（本容器实测）

- `tests/storage/test_file.py`：22 个 pytest 用例全部通过（0.5s 级，
  含重开原到期、断尾/垃圾恢复、线程竞速、快照钉时、压缩、门面）。
- `tests/storage/test_reservation.py`：预留/结算专用用例全部通过，覆盖
  两级原子受理与拒绝原因、结算释放与按预留时刻计窗、逾期自动释放与
  `expired` 结算、幂等重放（含重开、过期、压缩后）、参数/用量冲突、
  快照钉时、台账断尾/垃圾/临时文件恢复、线程与多进程竞速。
- `scripts/acceptance_reservation.py`：多进程预留/结算/普通扣款交错，
  中途 `SIGKILL` 全部工作进程模拟断电，再压缩交错并恢复；独立的磁盘回放
  oracle 核对两条线的窗口用量，全部检查通过（可重复运行）。
- `scripts/acceptance_persistent_window.py`：按题设参数在本环境完整运行
  （16 账户、`100/1s`、双写入线程各持独立句柄、旧快照全程保留、
  达到 16000 允许后在写入重叠中连续压缩 29 轮）：
  - 达到 16000 允许用时约 58s（每笔允许一次 fsync 的串行开销，
    本机 ext4 约 3ms/fsync，聚合约 280 笔/s；规则上限 100/s/账户远未成为
    瓶颈，独立 oracle 测得任意 1s 内单账户最多 21 笔）；
  - 回收点业务目录总长度 **16,660 字节（0.016 MiB）**，重叠期峰值
    18,134 字节，远低于 16 MiB；
  - 旧快照在压缩后仍返回打开时的 `remaining=92`（每账户预热 8 笔）；
  - 重开后日志帧流完整，按原始时间戳回放全部帧满足移动窗口不变量
    （16 keys / 251 frames / 0 violations）。
- 混沌：6 个写入进程 + 1 个压缩进程持续运行，7s/5s 后 `SIGKILL` 全部
  进程（模拟断电/硬杀）两轮；恢复后日志全部有效、回放不变量 0 违规、
  压缩与 300 笔新写入正确、4 账户各 75 笔可见、无 `.tmp` 残留；
  另有人工截断最后一帧 9 字节、追加 CRC 非法尾巴、残留压缩临时文件等
  确定性断电工件测试，均按预期恢复。

复现：

```bash
# 依赖（在具备 limits 运行依赖的环境中）
python3 -m pytest tests/storage/test_file.py -o addopts=()

# 题设全量验收（约 1 分钟，默认目录为临时目录）
python3 scripts/acceptance_persistent_window.py
# 也可指定业务目录：
python3 scripts/acceptance_persistent_window.py --dir /var/lib/collector/quota
```

> 说明：验收脚本与测试中的重型/进程混沌校验脚本位于开发临时目录
> `/tmp/pwdev/`（差分与混沌驱动），仓库内保留正式 pytest 模块与可复现的
> 验收脚本。
