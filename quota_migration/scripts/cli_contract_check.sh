#!/usr/bin/env bash
# Validates the headline operator contract:
#   quota-migrate migrate --tenant <t> --source <redisA> --target <redisB>
#     --app-urls <a1>,<a2> --wait-reloaded-prefix <prefix>
# while two app instances are reloaded to the target at staggered times.
# Uses two real local Redis processes and two real app processes (no Docker).
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
export PYTHONPATH="$HERE:$ROOT${PYTHONPATH:+:$PYTHONPATH}"

REDIS_SERVER="$(command -v redis-server || true)"
REDIS_CLI="$(command -v redis-cli || true)"
if [ -z "$REDIS_SERVER" ] && [ -x "$HOME/redis-local/usr/bin/redis-server" ]; then
  REDIS_SERVER="$HOME/redis-local/usr/bin/redis-server"
  REDIS_CLI="$HOME/redis-local/usr/bin/redis-cli"
  export LD_LIBRARY_PATH="$HOME/redis-local/usr/lib/x86_64-linux-gnu${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
fi
[ -n "$REDIS_SERVER" ] || { echo "redis-server not found" >&2; exit 2; }

T="${QM_CLI_TEST_DIR:-/tmp/qm-cli-contract}"
RA="${QM_CLI_A_PORT:-16491}"; RB="${QM_CLI_B_PORT:-16492}"
P1="${QM_CLI_APP1_PORT:-18191}"; P2="${QM_CLI_APP2_PORT:-18192}"
rm -rf "$T"; mkdir -p "$T/ra" "$T/rb"

cleanup() {
  kill "${APP1_PID:-0}" "${APP2_PID:-0}" 2>/dev/null || true
  [ -n "$REDIS_CLI" ] && { "$REDIS_CLI" -p "$RA" shutdown nosave 2>/dev/null || true; \
                          "$REDIS_CLI" -p "$RB" shutdown nosave 2>/dev/null || true; }
}
trap cleanup EXIT

"$REDIS_SERVER" --port "$RA" --bind 127.0.0.1 --save "" --appendonly no --dir "$T/ra" --logfile "$T/ra.log" --daemonize yes
"$REDIS_SERVER" --port "$RB" --bind 127.0.0.1 --save "" --appendonly no --dir "$T/rb" --logfile "$T/rb.log" --daemonize yes
sleep 1
python3 - "$RA" "$RB" <<'PY'
import sys, redis
for p in (int(sys.argv[1]), int(sys.argv[2])):
    redis.Redis(host="127.0.0.1", port=p).flushdb()
PY

TENANT_ID=a INSTANCE_ID=cli-a1 PORT="$P1" REDIS_URI="redis://127.0.0.1:$RA/0" KEY_PREFIX=LIMITS \
  nohup python3 -m qm.server >"$T/app1.log" 2>&1 & APP1_PID=$!
TENANT_ID=a INSTANCE_ID=cli-a2 PORT="$P2" REDIS_URI="redis://127.0.0.1:$RA/0" KEY_PREFIX=LIMITS \
  nohup python3 -m qm.server >"$T/app2.log" 2>&1 & APP2_PID=$!
for p in "$P1" "$P2"; do
  for _ in $(seq 1 100); do
    python3 -c "import urllib.request;urllib.request.urlopen('http://127.0.0.1:$p/healthz',timeout=2)" 2>/dev/null && break
    sleep 0.2
  done
done
echo "[cli-test] apps healthy on $P1/$P2"

python3 - <<PY
from qm.httpjson import http_json
r = http_json('POST', 'http://127.0.0.1:$P1/v1/quota/deduct',
              {'account': 'station-7', 'rule': 'collect', 'units': 8})
assert r['allowed'] and r['remaining'] == 2, r
print('[cli-test] seeded A station-7 = 8, remaining=2')
PY

"$HERE/bin/quota-migrate" migrate \
  --tenant a --source "redis://127.0.0.1:$RA/0" --target "redis://127.0.0.1:$RB/0" \
  --source-prefix LIMITS --target-prefix LIMITS_A \
  --app-urls "http://127.0.0.1:$P1,http://127.0.0.1:$P2" \
  --wait-reloaded-prefix LIMITS_A --reload-timeout 45 --sync-interval 0.05 \
  >"$T/migrate.log" 2>&1 &
MIG_PID=$!
sleep 1.5
echo "[cli-test] reload app-a1 to target"
python3 -m qm.adminctl config --url "http://127.0.0.1:$P1" \
  --redis-uri "redis://127.0.0.1:$RB/0" --key-prefix LIMITS_A >"$T/reload1.json"
sleep 2.5
echo "[cli-test] reload app-a2 (staggered)"
python3 -m qm.adminctl config --url "http://127.0.0.1:$P2" \
  --redis-uri "redis://127.0.0.1:$RB/0" --key-prefix LIMITS_A >"$T/reload2.json"

for _ in $(seq 1 120); do kill -0 "$MIG_PID" 2>/dev/null || break; sleep 0.5; done
if kill -0 "$MIG_PID" 2>/dev/null; then
  echo "[cli-test] migrate CLI timed out" >&2; tail -40 "$T/migrate.log" >&2; exit 1
fi
set +e
wait "$MIG_PID"
MIG_RC=$?
set -e
echo "[cli-test] migrate rc=$MIG_RC"
tail -12 "$T/migrate.log"
[ "$MIG_RC" -eq 0 ] || { echo "--- migrate log ---"; cat "$T/migrate.log"; exit 1; }

"$HERE/bin/quota-migrate" verify --tenant a \
  --source "redis://127.0.0.1:$RA/0" --target "redis://127.0.0.1:$RB/0" \
  --source-prefix LIMITS --target-prefix LIMITS_A \
  | python3 -c "import json,sys; d=json.load(sys.stdin); assert d['equal'], d; print('[cli-test] verify equal; keys=', [(k['source_key'].split(':')[-1], k['source_len']) for k in d['keys']])"

python3 - <<PY
from qm.httpjson import http_json
import redis
r = http_json('POST', 'http://127.0.0.1:$P1/v1/quota/deduct',
              {'account': 'station-7', 'rule': 'collect', 'units': 1})
assert r['allowed'] and r['remaining'] == 1, r
assert r['authority']['phase'] == 'done' and r['authority']['prefix'] == 'LIMITS_A', r['authority']
q = http_json('GET', 'http://127.0.0.1:$P2/v1/quota/remaining?account=station-7&rule=collect')
assert q['used'] == 9 and q['remaining'] == 1, q
rb = redis.Redis(host='127.0.0.1', port=$RB, decode_responses=True)
ra = redis.Redis(host='127.0.0.1', port=$RA, decode_responses=True)
assert rb.llen('LIMITS_A:COLLECT/station-7/10/1/minute') == 9
assert ra.llen('LIMITS:COLLECT/station-7/10/1/minute') == 8  # frozen at cutover
print('[cli-test] post-cutover writes land in target LIMITS_A; source frozen at 8; cross-instance query consistent')
PY
echo "CLI_CONTRACT_OK"
