# 租户配额在线迁移：limits Redis 移动窗口（两租户 / 双 Redis）

本目录实现题设能力：**把甲租户基于 `limits` Redis 移动窗口的配额数据，在线迁移到乙租户所在的同一套 Redis**；迁移期间两个租户、甲的两个应用实例、两个以上独立客户端持续受理请求，不错账、不超扣、不出现连接错误/超时。

仓库根目录就是任务给定的 [`limits`](https://github.com/alisaifee/limits) 源码（移动窗口实现见 `limits/resources/redis/lua_scripts/acquire_moving_window.lua`）。本方案的应用直接使用这份 `limits` 的 `RedisStorage` + `MovingWindowRateLimiter` 所注册的 Lua 脚本与键构造，磁盘格式与既有租户完全一致。

## 0. 一句话结论与已验证结果

- 迁移命令一次指定**租户 + 源/目标两套 Redis**：

  ```bash
  ./bin/quota-migrate migrate --tenant a \
    --source redis://redis-a:6379/0 --target redis://redis-b:6379/0 \
    --source-prefix LIMITS --target-prefix LIMITS_A \
    --app-urls http://app-a1:8080,http://app-a2:8080 \
    --wait-reloaded-prefix LIMITS_A
  ```

- 最终一次 `normal` 全时序端到端运行（`./run_local.sh normal`，真实 Redis 7.0 进程 + 真实应用/客户端进程，与 Compose 同一套代码）：
  - 时长 **48.4s**，客户端请求记录 **36,883** 条（扣款 13,107、余量查询 23,776），分布在 app-a1=12,048 / app-a2=12,045 / app-b=12,790；
  - **传输/HTTP/非预期失败 0 条**；
  - 甲 `station-7` 原 8 单位时间戳原样落到目标 `LIMITS_A:...`，余量 2 由两个独立客户端容器竞速：**client-a1 恰好抢到 1、client-a2 恰好抢到 1**，其余 2,046 次全部为配额拒绝；
  - 乙同名 `station-7` 原 2 单位保留在目标默认前缀 `LIMITS:...`，余量 8 被竞速**恰好扣满 8**，2,392 次拒绝、0 错误；
  - 6 个账户（两租户 × `station-7/8/9/10`）的最终 Redis 列表与日志中所有已允许扣款的时间戳多重集**逐一精确相等**（连续移动窗口历史可重放）；
  - 旧源 Redis 被 `SHUTDOWN` 后，`post` 阶段 5,000 条请求与驱动直连探针全部正常，校验器确认源端口已不可达；
  - 7 项验收检查全部 `PASS`：证据在 `.run/logs/VERDICT.json`、`scenario_timeline.json`、`cutover_state.json`、`race_baseline.json`、`seed.json`、`source_snapshot.json`。
- 协议级自检 `python3 -m qm.selftest`：**26/26 通过**，含切换瞬间 12 线程持续冲击下的屏障切换、历史精确对账、3 秒短窗口“按原始时间戳过期”、24 线程最后单位竞速。
- 命令行契约脚本 `scripts/cli_contract_check.sh`：**CLI 幸福路径通过**（错峰重载 → rc=0 → `verify` 相等 → 切换后写入目标、源冻结）。

> 说明：开发本方案的 agent 容器内没有 Docker 守护进程（无 `docker` CLI/socket），因此容器拓扑通过 `run_local.sh` 用**真实 redis-server 进程 + 真实 HTTP 应用进程 + 独立客户端进程**完成了同等强度的端到端验证；`docker-compose.yml` 已通过 YAML 结构校验，`run_compose.sh` 是在带 Docker 的评测/部署主机上的一键容器化入口。

## 1. 问题本质与数据格式

`limits` 的 Moving Window 在 Redis 中为每个限额项维护一个 **LIST**：

- 键：`<key_prefix>:<namespace>/<account>/<amount>/<multiples>/<granularity>`
- 题设规则“任意连续 60 秒最多 10 单位”= `RateLimitItemPerMinute(amount=10, namespace="COLLECT")`，账户 `station-7`：
  - 键名：`LIMITS:COLLECT/station-7/10/1/minute`（`key_prefix` 默认 `LIMITS`，即题述“默认命名空间”）；
  - 值：时间戳字符串列表，新批次 `LPUSH` 到表头，一次扣 `N` 单位写入 `N` 个相同时间戳，`LTRIM` 保留至多 `limit` 条，键 TTL=窗口秒数；
  - 判定（原子 Lua）：检查倒数 `limit-amount` 位置的条目是否仍在窗口内，是则拒绝（**不写任何成员**），否则写入并裁剪。

两个租户各有一套 Redis 且都用默认 `LIMITS` 前缀时，甲把应用地址改成乙的 Redis 后，同名键 `LIMITS:COLLECT/station-7/...` 直接相撞：甲的 8 个时间戳留在旧库，新地址读到的是乙的 2 个。

### 解法：租户作用域前缀 + 权威切换协议

并入同一套 Redis 后，给甲分配**租户专属前缀** `LIMITS_A`，乙继续用 `LIMITS`：

```
redis-b（目标，两租户共用）
├── LIMITS:COLLECT/station-7/10/1/minute        # 乙：原 2 单位，保持不动
├── LIMITS:COLLECT/station-8/...                # 乙其它账户
├── LIMITS_A:COLLECT/station-7/10/1/minute       # 甲：从 redis-a 原样迁入的 8 单位
├── LIMITS_A:COLLECT/station-8/...               # 甲其它账户（含换库期间无请求的账户）
└── QUOTA_MIG:tenant:a:manifest                # 迁移控制面（不属于配额数据）
```

同名账户、同规则、不同历史在同一 Redis 中由前缀彻底隔离；各自的余量/扣款/到期独立。

## 2. 在线迁移协议（关键正确性设计）

朴素“复制一次 + 各实例自行改地址重载”会在错峰重载期间产生**双权威脑裂**：已重载的实例写目标副本、未重载的实例写源，两边各自按同一限额放行，可能超扣，且日志无法对应同一条历史。本方案用一个**清单驱动的单权威 + 全局屏障切换**消除该窗口：

```
阶段 syncing（持续，覆盖整个错峰重载期）
  migrator 每 0.1s 把源 LIMITS:* 全量对账复制到目标 LIMITS_A:*
            （LIST 成员按原顺序、原时间戳、原 TTL 复制；幂等）
  并向源、目标两个 Redis 都发布 manifest: phase=syncing, authority=源/LIMITS
  每个应用实例（无论配置是否已重载）每 0.2s 读自己所连 Redis 上的 manifest，
  所有租户 a 的扣款/查询一律路由到【源权威】——因此 a1 先重载到目标地址后，
  它的配额操作仍然落在源库；a2 未重载也落在源库。任意重载进度都只有一个计数权威。

阶段 barrier（切换线性化点）
  停止对账循环；发布 phase=barrier；migrator 依次调用每个甲应用的
  POST /admin/migration/barrier：
    应用关闭屏障闸门 → 新配额请求在应用内排队等待 → 等待在途操作归零 → ACK
  所有甲实例都 ACK 后，源上甲的配额键完全静止。

阶段 cutover（复制 + 校验 + 翻转 + 恢复）
  对静止的源做两次最终对账，并逐键精确比较成员（cutover_state.json）；
  向两套 Redis 发布 phase=done, authority=目标/LIMITS_A；
  调用每个应用 POST /admin/migration/resume：
    应用强制刷新 manifest、打开闸门，排队请求全部对【目标历史】原子执行。
```

- 线性化点就是“所有应用屏障 ACK”的瞬间：此前所有已允许用量都在源并被完整复制；此后所有操作都在目标。**不存在两段并发执行同一账户限额的路径**，因此竞速最后单位时不可能超扣，每条响应都能对应同一条连续历史。
- 屏障只造成毫秒~秒级的应用内排队（实测 < 1s 量级），HTTP 连接始终保持、客户端超时设 30s，因此对客户端表现为正常的允许/拒绝/余量结果，**没有连接错误或超时**。
- 复制保留的是**绝对时间戳**而非重新打戳，所以每笔用量仍按 `原始 stamp + 60s` 到期；短窗口自检专门验证了这一点。
- 控制键统一在 `QUOTA_MIG:*`，与 `LIMITS:*` 配额数据分离；迁移只扫描/复制 `--source-prefix` 下的键，不会碰乙的 `LIMITS:*`。
- 切换完成后甲的两个实例配置均已指向 `redis-b` + `LIMITS_A`（驱动会等待两个 `/healthz` 都报告新前缀才切换）；源 `redis-a` 可随时关闭——E2E 中驱动实际对源执行了 `SHUTDOWN NOSAVE` 并继续压测。

## 3. 目录结构

```
quota_migration/
├── README.md                     # 本文件
├── docker-compose.yml            # 题设容器拓扑：2 Redis + 3 应用 + 3 客户端 + driver/verifier/migrator
├── run_compose.sh                # 【Docker 一键】建栈→播种→客户端→错峰重载→迁移→竞速→关旧库→校验
├── run_local.sh                  # 【无 Docker 一键】用本机真实 redis-server + 应用/客户端进程跑同一剧本
├── migrate.py / verify.py / scenario.py   # 根级薄入口（等价 python -m qm.migration.cli 等）
├── bin/quota-migrate            # 迁移 CLI 包装器（加入 PYTHONPATH 后 python3 -m qm.migration.cli）
├── scripts/cli_contract_check.sh# CLI 契约幸福路径自检
├── deploy/Dockerfile             # 基于 python:3.12-slim，COPY 仓库内 limits/ 与 qm/
├── requirements.txt
├── qm/
│   ├── config.py                 # 规则（10/60 = limits PerMinute COLLECT）与应用配置（env/JSON 文件）
│   ├── limits_backend.py         # 直接调用 limits 注册的移动窗口 Lua；返回精确 stamp/entries/余量
│   ├── router.py                 # manifest 权威路由 + 屏障/在途计数
│   ├── server.py                 # stdlib ThreadingHTTPServer：配额 API + admin 重载/屏障
│   ├── adminctl.py               # 应用管理 CLI（health/state/config/barrier/resume）
│   ├── httpjson.py               # 标准库 JSON HTTP 助手
│   ├── selftest.py               # 26 项协议/并发/过期自检
│   ├── migration/
│   │   ├── model.py              # 键映射、LIST 保真复制、对账、快照
│   │   ├── protocol.py           # manifest / stop / heartbeat 控制面
│   │   ├── runner.py             # SyncRunner + MigrationOrchestrator（sync/cutover）
│   │   └── cli.py                # migrate / sync / cutover / status / verify 子命令
│   ├── clients/loadgen.py        # 独立并发客户端：混合扣款/查询、控制文件分阶段、同步竞速、JSONL 日志
│   └── verifier/
│       ├── verify.py             # 7 类验收检查 + VERDICT.json
│       └── scenario.py          # 端到端剧本编排（local/compose 两种模式）
└── .run/logs/                    # 最近一次运行的全部证据（JSONL 日志、VERDICT、时间线、快照）
```

## 4. 怎么跑

### 4.1 容器拓扑（评测/部署主机，需 Docker + Compose v2）

```bash
cd /workspace/quota_migration
./run_compose.sh normal        # 约 1 分钟；开发调试可用 fast
```

脚本依次：`down -v` 清理 → 构建镜像（上下文为 `/workspace`，直接使用仓库内 `limits`）→ 起 `redis-a`/`redis-b` 并等健康 → 起 `app-a1`/`app-a2`/`app-b` → 起三个独立客户端容器 `client-a1`/`client-a2`/`client-b`（`WAIT_FOR_CONTROL=1`，等驱动发令）→ 运行 `driver` 容器执行完整剧本（播种甲 8/乙 2、持续混合负载、启动同步、**相隔 8s 错峰重载 a1/a2**、屏障切换、两客户端争抢甲最后 2 单位、乙竞速 8 单位、查询波、快照、**关闭 redis-a**、关库后负载）→ 运行独立 `verifier` 容器 → 收集证据到 `.run/compose-evidence/`。任一校验失败脚本以非零码退出。

端口（仅用于本机排查，Compose 网络内服务名互通）：Redis `16379/16380`；应用 `18081(a1)/18082(a2)/18083(b)`。

也可以手动用 Compose 调用迁移 CLI：

```bash
docker compose run --rm migrator migrate --tenant a \
  --source redis://redis-a:6379/0 --target redis://redis-b:6379/0 \
  --source-prefix LIMITS --target-prefix LIMITS_A \
  --app-urls http://app-a1:8080,http://app-a2:8080 \
  --wait-reloaded-prefix LIMITS_A --reload-timeout 120
```

### 4.2 无 Docker 的本机验证（本环境实际执行的路径）

需要 `python3`（已装 `redis`/`deprecated`/`packaging` 用户包）与 `redis-server`；脚本会自动复用 `~/.local` 之外、解压在 `~/redis-local` 的 Redis 7.0 二进制（带 `LD_LIBRARY_PATH`），也会使用 PATH 中的 redis：

```bash
cd /workspace/quota_migration
./run_local.sh normal         # 或 fast
```

它启动两个真实 redis 进程（127.0.0.1:16379 源 / 16380 目标）、三个真实应用进程（18081-18083），由 `scenario.py` 拉起三个独立客户端进程并在结束时自动清理（源库由剧本关闭）。终端末尾打印 7 项检查结论，完整证据在 `.run/logs/`。

协议自检（需两个 Redis，会 FLUSH 对应 DB）：

```bash
# 先在 16379/16380 准备两个 redis（或用 QM_SELFTEST_SOURCE/TARGET 指定）
PYTHONPATH=/workspace/quota_migration:/workspace python3 -m qm.selftest
scripts/cli_contract_check.sh
```

### 4.3 单独使用迁移 CLI（核心交付）

```bash
# 一条命令完成：持续同步 → 等待所有甲应用重载到新前缀 → 收敛 → 屏障切换
./bin/quota-migrate migrate --tenant a \
  --source  redis://user:pass@redis-a:6379/0 \
  --target  redis://user:pass@redis-b:6379/0 \
  --source-prefix LIMITS \                 # 甲原库的 limits key_prefix（默认 LIMITS）
  --target-prefix LIMITS_A \               # 目标库上给甲的租户专属前缀（缺省 LIMITS_TENANT_A）
  --app-urls http://app-a1:8080,http://app-a2:8080 \
  --wait-reloaded-prefix LIMITS_A \       # 等待各实例 /healthz 报告新前缀（错峰重载安全）
  --reload-timeout 120 --sync-interval 0.1

# 或拆成两段：先跑长期同步 sidecar（重载期间一直跑）
./bin/quota-migrate sync --tenant a --source ... --target ... \
  --source-prefix LIMITS --target-prefix LIMITS_A &
# 应用逐个重载配置后，执行屏障切换
./bin/quota-migrate cutover --tenant a --source ... --target ... \
  --source-prefix LIMITS --target-prefix LIMITS_A \
  --app-urls http://app-a1:8080,http://app-a2:8080

./bin/quota-migrate status  --tenant a --source ... --target ...
./bin/quota-migrate verify  --tenant a --source ... --target ...   # 逐键精确比对
```

CLI 同样可用根级入口：`python3 migrate.py ...`（自动补 `sys.path`）。

## 5. 应用 API 与配置重载

应用是标准库 `ThreadingHTTPServer` + 真实 `limits` 后端（`qm/server.py`），每个实例一个进程/容器：

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/healthz` | 存活 + 当前配置 + **权威路由状态**（phase/uri/prefix/epoch）+ 屏障状态 |
| GET | `/readyz` | 对当前权威 Redis `PING` |
| POST | `/v1/quota/deduct` | body `{"account":"station-7","rule":"collect","units":N}`，`N` 为正整数；返回 `allowed/reason/limit/window_seconds/used/remaining/reset_at/stamp_s/entries/authority` |
| GET | `/v1/quota/remaining?account=station-7&rule=collect` | 只读余量，字段同上（`allowed=null`） |
| POST | `/admin/config` | 热更新 `redis_uri/key_prefix/...` 并重建后端、立即刷新 manifest（即“配置重载”） |
| POST | `/admin/reload` | 重新读取 `CONFIG_FILE`（JSON） |
| POST | `/admin/migration/barrier` | 全局排水屏障（迁移器调用，带 token） |
| POST | `/admin/migration/resume` | 切换后恢复 |
| GET | `/admin/state` | 完整运行状态（需 token） |

配置来源：环境变量 `TENANT_ID / INSTANCE_ID / REDIS_URI / KEY_PREFIX / PORT / MIGRATION_TOKEN / QM_RULES_JSON / CONFIG_FILE`；支持 `SIGHUP` 重新读取 `CONFIG_FILE`。管理操作可用 `python -m qm.adminctl --url http://app-a1:8080 config --redis-uri redis://redis-b:6379/0 --key-prefix LIMITS_A`（`--url` 放在子命令前后均可）。

业务语义严格保持 limits：`allowed=false` 只可能是 `insufficient_quota` 或 `units_exceed_limit`，且 Lua 在拒绝路径不写任何成员；客户端只记录观测到的响应，**不对扣款做重试**（避免超时后重复扣款）。

## 6. 验收校验器（`qm/verifier/verify.py`）

`run_compose.sh` 的 `verifier` 容器与 `scenario.py` 内置校验使用同一套检查，读取所有客户端 JSONL（每条请求一行，含 `app_url/phase/race_id/响应/错误/时延`）与 Redis 真值：

1. `independent_clients_concurrent`：≥2 个独立 `client-*`，各自同时有扣款与查询、请求量充足、时间区间重叠；
2. `zero_transport_and_unexpected_failures`：任何 `error`、非 200、信封 `ok!=true` 都计失败（最终运行 = 0）；
3. `response_contract`：`used+remaining==limit`、取值范围、允许/拒绝原因契约；
4. `continuous_history_reconciliation`：按 `(租户,账户,规则)` 汇总日志中所有**已允许**扣款的 `stamp_s×units` 多重集，与目标 Redis 对应键的 LIST 时间戳多重集精确比对（窗口内为 exact 模式；跨过期则按活跃窗口比对），并断言 `valid≤limit`；
5. `race_last_units_geometry`：竞速前记录的 `baseline_remaining` 必须等于竞速日志中允许数，竞速后余量必须为 0，ACK 汇总与日志一致、错误为 0；
6. `preservation_and_tenant_independence`：种子批次时间戳在迁移后前缀中逐批存在；A 时间戳不出现在 B 的 `LIMITS:` 键、反之亦然；两套物理键都存在；`cutover_state.final_equal=true`；
7. `service_after_old_redis_shutdown`：关源后 `post` 阶段有来自 ≥2 客户端的足量请求且零错误、驱动探针全 ok、源 Redis 确实不可达。

结论写入 `<logs>/VERDICT.json`，任一 critical 检查失败进程退出码为 1。

## 7. 关键实现取舍与生产化说明

- **为什么需要应用参与屏障**：两个独立 Redis 之间没有跨实例事务；错峰重载必然存在“部分实例已指向新库”的时刻。manifest 把“重载配置”和“切换权威”解耦：重载只改变实例的本地配置，权威由迁移协议在全局屏障后原子翻转，保证任意时刻租户 A 只有一个计数权威。若所有应用都由同一编排器在同一时刻整体切换且能接受短暂停写，也可只用 `sync` + 最终复制；本方案选择了对“不同时间重载”最强健的屏障协议。
- **复制保真**：移动窗口状态就是带绝对时间戳的 LIST，按成员原样复制即可保留原定到期时间；不使用 `FLUSH`/重建计数，不重新打时间戳。`copy_key` 对 LIST 用 `LRANGE`+`RPUSH`+原 TTL，对其它类型回退 `DUMP/RESTORE REPLACE`。
- **规模**：当前对账循环每 0.1s 全量扫描租户前缀；题设规模（每键 ≤ limit 条、键数有限）绰绰有余。生产大规模可改为 Redis 复制/键级增量事件或按账户分片迁移（协议与屏障不变，`model.py` 的复制原语可替换为增量源）。
- **时钟**：容器与宿主机共享内核时钟；响应回显的 `stamp_s` 直接来自传给 limits Lua 的同一时间值，校验用 1e-6 容差做多重集比对。
- **安全/鉴权**：示例用无密码 Redis 与固定管理 token；生产请给 Redis 加 `requirepass`/TLS（URI 支持 `redis://:pwd@`、`rediss://`），并把 `MIGRATION_TOKEN` 改为密钥管理。
- **幂等**：对账复制幂等（目标前缀为该租户专属）；屏障/恢复可重入；迁移命令重复执行会重新收敛并再次切换。
- **不影响乙**：同步只写目标上的 `LIMITS_A:*` 与 `QUOTA_MIG:tenant:a:*`；乙的 `LIMITS:*` 全程不被迁移器读写。

## 8. 复现本次证据

```bash
cd /workspace/quota_migration
./run_local.sh normal
python3 -m json.tool .run/logs/VERDICT.json | head -80
cat .run/logs/race_baseline.json
cat .run/logs/cutover_state.json | head -40
```

最近一次运行的原始日志（约 37k 条请求记录）在 `.run/logs/client-a1.jsonl`、`client-a2.jsonl`、`client-b.jsonl`；终端完整输出在 `.run/e2e-final.log` 与 `.run/scenario-normal.log`。
