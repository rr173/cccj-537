# 租户配额在线迁移任务 —— 交付物入口

完整方案、协议说明与验证结果见 **[`quota_migration/README.md`](quota_migration/README.md)**。

一键验证（本机无 Docker 也可运行，使用真实 redis-server 进程 + 真实应用/客户端进程）：

```bash
cd /workspace/quota_migration
./run_local.sh normal
```

容器拓扑（2 个 Redis 容器、甲 2 个应用容器、3 个独立客户端容器、driver/verifier）：

```bash
cd /workspace/quota_migration
./run_compose.sh normal   # 需 Docker + Compose v2
```

核心迁移命令（一次指定租户与源/目标两套 Redis）：

```bash
cd /workspace/quota_migration
./bin/quota-migrate migrate --tenant a \
  --source redis://redis-a:6379/0 --target redis://redis-b:6379/0 \
  --source-prefix LIMITS --target-prefix LIMITS_A \
  --app-urls http://app-a1:8080,http://app-a2:8080 \
  --wait-reloaded-prefix LIMITS_A
```

最近一次完整运行的验收结论：`quota_migration/.run/logs/VERDICT.json`（7/7 PASS，36,883 条请求零失败）。
