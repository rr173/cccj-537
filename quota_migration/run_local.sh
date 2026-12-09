#!/usr/bin/env bash
# No-Docker end-to-end verification: runs TWO REAL redis-server processes
# (source/target), THREE real quota app processes (app-a1, app-a2, app-b) and
# lets qm.verifier.scenario spawn THREE independent client processes.  This is
# the same code path as the containerized topology (docker-compose.yml +
# run_compose.sh), just with processes instead of containers.
#
# Usage:  ./run_local.sh [fast|normal]
# Env:    QM_TIMING (default normal), QM_REDIS_A_PORT (16379), QM_REDIS_B_PORT (16380)
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"   # /workspace (the limits checkout)
RUN="$HERE/.run"
LOGS="$RUN/logs"
mkdir -p "$LOGS" "$RUN/redis-a" "$RUN/redis-b" "$RUN/app-logs"

TIMING="${1:-${QM_TIMING:-normal}}"
A_PORT="${QM_REDIS_A_PORT:-16379}"
B_PORT="${QM_REDIS_B_PORT:-16380}"
A_APP_PORT="${QM_APP_A1_PORT:-18081}"
A2_APP_PORT="${QM_APP_A2_PORT:-18082}"
B_APP_PORT="${QM_APP_B_PORT:-18083}"

export PYTHONPATH="$HERE:$ROOT${PYTHONPATH:+:$PYTHONPATH}"
export PYTHONUNBUFFERED=1

# Ensure the Python dependencies of the qm package / limits runtime exist.
# In the agent image they are already installed for the node user; this block
# makes the script self-healing on a fresh machine with network access.
if ! python3 -c "import redis, deprecated, packaging" >/dev/null 2>&1; then
  echo "[run-local] installing Python dependencies into $RUN/pylibs"
  mkdir -p "$RUN/pylibs"
  python3 -m pip install -q --target "$RUN/pylibs" -r "$HERE/requirements.txt" \
    || python3 -m pip install -q --user --break-system-packages -r "$HERE/requirements.txt"
  export PYTHONPATH="$RUN/pylibs:$PYTHONPATH"
fi

# Locate a working redis-server/redis-cli (system install or the user-local
# extracted Debian packages used inside the agent container).
REDIS_SERVER="$(command -v redis-server || true)"
REDIS_CLI="$(command -v redis-cli || true)"
if [ -z "$REDIS_SERVER" ] && [ -x "$HOME/redis-local/usr/bin/redis-server" ]; then
  REDIS_SERVER="$HOME/redis-local/usr/bin/redis-server"
  REDIS_CLI="$HOME/redis-local/usr/bin/redis-cli"
  export LD_LIBRARY_PATH="$HOME/redis-local/usr/lib/x86_64-linux-gnu${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
fi
[ -n "$REDIS_SERVER" ] || { echo "redis-server not found; install redis or set QM_REDIS_SERVER" >&2; exit 2; }
echo "[run-local] redis-server: $REDIS_SERVER"

redis_alive() { # port
  python3 - "$1" <<'PY'
import socket, sys
port=int(sys.argv[1])
s=socket.socket(); s.settimeout(1)
try:
    s.connect(("127.0.0.1", port)); print("up"); sys.exit(0)
except OSError:
    sys.exit(1)
finally:
    s.close()
PY
}

start_redis() { # port dir name
  local port="$1" dir="$2" name="$3"
  if redis_alive "$port" >/dev/null 2>&1; then
    echo "[run-local] redis $name already listening on $port (reusing)"
    return
  fi
  echo "[run-local] starting redis $name on port $port"
  "$REDIS_SERVER" --port "$port" --bind 127.0.0.1 \
    --save "" --appendonly no \
    --dir "$dir" --logfile "$dir/redis.log" \
    --pidfile "$dir/redis.pid" --daemonize yes
  for _ in $(seq 1 50); do
    if redis_alive "$port" >/dev/null 2>&1; then return; fi
    sleep 0.1
  done
  echo "redis $name failed to start; see $dir/redis.log" >&2; exit 1
}

start_redis "$A_PORT" "$RUN/redis-a" source-a
start_redis "$B_PORT" "$RUN/redis-b" target-b

# Fresh data for the scenario.
python3 - "$A_PORT" "$B_PORT" <<'PY'
import sys, redis
for port in (int(sys.argv[1]), int(sys.argv[2])):
    r = redis.Redis(host="127.0.0.1", port=port, socket_timeout=5)
    r.flushdb()
    print(f"[run-local] flushed redis on {port}")
PY

# Clean previous evidence logs (keep the directory).
rm -f "$LOGS"/*.jsonl "$LOGS"/control.json "$LOGS"/*.json "$LOGS"/*.tmp
rm -rf "$LOGS/acks" && mkdir -p "$LOGS/acks"

PIDS=()
cleanup() {
  set +e
  for pid in "${PIDS[@]:-}"; do
    [ -n "$pid" ] && kill "$pid" 2>/dev/null || true
  done
  # The scenario shuts source-a itself; make sure target-b is stopped too.
  if [ -n "$REDIS_CLI" ]; then
    LD_LIBRARY_PATH="${LD_LIBRARY_PATH:-}" "$REDIS_CLI" -p "$B_PORT" shutdown nosave 2>/dev/null || true
    LD_LIBRARY_PATH="${LD_LIBRARY_PATH:-}" "$REDIS_CLI" -p "$A_PORT" shutdown nosave 2>/dev/null || true
  fi
  wait 2>/dev/null || true
}
trap cleanup EXIT INT TERM

start_app() { # name port tenant redis-uri prefix
  local name="$1" port="$2" tenant="$3" uri="$4" prefix="$5"
  echo "[run-local] starting app $name on :$port (tenant=$tenant prefix=$prefix)"
  TENANT_ID="$tenant" INSTANCE_ID="$name" PORT="$port" \
  REDIS_URI="$uri" KEY_PREFIX="$prefix" \
  MIGRATION_TOKEN="quota-migrate-token" QM_LOG_LEVEL="INFO" \
    nohup python3 -m qm.server >"$RUN/app-logs/$name.log" 2>&1 &
  PIDS+=("$!")
}

start_app app-a1 "$A_APP_PORT" a "redis://127.0.0.1:$A_PORT/0" LIMITS
start_app app-a2 "$A2_APP_PORT" a "redis://127.0.0.1:$A_PORT/0" LIMITS
start_app app-b  "$B_APP_PORT"  b "redis://127.0.0.1:$B_PORT/0" LIMITS

wait_app() { # port name
  local port="$1" name="$2"
  for _ in $(seq 1 100); do
    if python3 - "$port" <<'PY'
import json, sys, urllib.request
port=sys.argv[1]
try:
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/healthz", timeout=2) as r:
        sys.exit(0 if r.status == 200 and json.loads(r.read()).get("ok") else 1)
except Exception:
    sys.exit(1)
PY
    then echo "[run-local] app $name healthy on :$port"; return 0; fi
    sleep 0.2
  done
  echo "app $name did not become healthy; tail log:" >&2
  tail -50 "$RUN/app-logs/$name.log" >&2 || true
  exit 1
}
wait_app "$A_APP_PORT" app-a1
wait_app "$A2_APP_PORT" app-a2
wait_app "$B_APP_PORT" app-b

echo "[run-local] running scenario timing=$TIMING (logs=$LOGS)"
set +e
python3 -m qm.verifier.scenario \
  --mode local \
  --logs-dir "$LOGS" \
  --timing "$TIMING" \
  --source-url "redis://127.0.0.1:$A_PORT/0" \
  --target-url "redis://127.0.0.1:$B_PORT/0" \
  --source-prefix LIMITS \
  --target-prefix LIMITS_A \
  --apps-a "http://127.0.0.1:$A_APP_PORT,http://127.0.0.1:$A2_APP_PORT" \
  --app-b "http://127.0.0.1:$B_APP_PORT" \
  2>&1 | tee "$RUN/scenario-$TIMING.log"
RC=${PIPESTATUS[0]}
set -e

echo
echo "================ VERDICT ($LOGS/VERDICT.json) ================"
if [ -f "$LOGS/VERDICT.json" ]; then
  python3 -c "import json,sys; v=json.load(open('$LOGS/VERDICT.json')); print('OVERALL:', 'PASS' if v['ok'] else 'FAIL'); [print(('PASS' if c['ok'] else 'FAIL'), c['name']) for c in v['checks']]"
fi
echo "[run-local] scenario exit=$RC; evidence in $LOGS and $RUN"
exit "$RC"
