#!/usr/bin/env bash
# Canonical containerized end-to-end run for the two-tenant online migration.
# Brings up two independent Redis containers, three quota app containers
# (two for tenant A), three independent client containers, runs the driver
# (seed -> continuous load -> staggered reloads -> sync -> barrier cutover ->
# races -> source shutdown -> verification), then runs the independent
# verifier and collects evidence under .run/compose-evidence/.
#
# Usage:  ./run_compose.sh [fast|normal]
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$HERE"
export QM_TIMING="${1:-${QM_TIMING:-normal}}"
export COMPOSE_PROJECT_NAME="${COMPOSE_PROJECT_NAME:-qm-quota-migration}"
EVID="$HERE/.run/compose-evidence"
mkdir -p "$EVID"

command -v docker >/dev/null 2>&1 || { echo "docker is required for run_compose.sh; use ./run_local.sh for a process-based verification" >&2; exit 2; }
docker compose version >/dev/null 2>&1 || { echo "docker compose v2 plugin required" >&2; exit 2; }

DC="docker compose"

echo "[compose] cleaning previous stack and logs volume"
$DC down -v --remove-orphans >/dev/null 2>&1 || true

echo "[compose] building image (uses the checked-out limits package)"
$DC build app-a1

echo "[compose] starting Redis containers"
$DC up -d redis-a redis-b
for i in $(seq 1 60); do
  if $DC exec -T redis-a redis-cli ping >/dev/null 2>&1 && \
     $DC exec -T redis-b redis-cli ping >/dev/null 2>&1; then break; fi
  sleep 0.5
done
$DC exec -T redis-a redis-cli ping
$DC exec -T redis-b redis-cli ping

echo "[compose] starting app containers (A has two independent instances)"
$DC up -d app-a1 app-a2 app-b
for svc in app-a1 app-a2 app-b; do
  for i in $(seq 1 100); do
    if $DC exec -T "$svc" python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8080/healthz', timeout=2)" >/dev/null 2>&1; then
      echo "[compose] $svc healthy"; break
    fi
    sleep 0.3
  done
done

echo "[compose] starting three independent client containers"
$DC up -d client-a1 client-a2 client-b
sleep 2

echo "[compose] running scenario driver (timing=$QM_TIMING)"
set +e
$DC --profile driver run --rm driver 2>&1 | tee "$EVID/driver.log"
DRIVER_RC=${PIPESTATUS[0]}
set -e

echo "[compose] running independent verifier container"
# Ensure client containers have flushed/exited before the standalone checker.
$DC stop client-a1 client-a2 client-b >/dev/null 2>&1 || true
set +e
$DC --profile verify run --rm verifier 2>&1 | tee "$EVID/verifier.log"
VERIFIER_RC=${PIPESTATUS[0]}
set -e

echo "[compose] collecting logs and verdict"
$DC logs --no-color > "$EVID/all-container-logs.txt" 2>&1 || true
$DC cp client-a1:/logs "$EVID/logs" >/dev/null 2>&1 || true
if [ -f "$EVID/logs/VERDICT.json" ]; then
  cp "$EVID/logs/VERDICT.json" "$EVID/VERDICT.json"
  python3 - <<PY || true
import json
v=json.load(open("$EVID/VERDICT.json"))
print("OVERALL:", "PASS" if v["ok"] else "FAIL")
for c in v["checks"]:
    print(("PASS" if c["ok"] else "FAIL"), c["name"])
PY
fi

echo "[compose] stopping stack (evidence preserved in $EVID)"
$DC down --remove-orphans >/dev/null 2>&1 || true

if [ "$DRIVER_RC" -ne 0 ] || [ "$VERIFIER_RC" -ne 0 ]; then
  echo "[compose] FAILED driver_rc=$DRIVER_RC verifier_rc=$VERIFIER_RC" >&2
  exit 1
fi
echo "[compose] SUCCESS"
