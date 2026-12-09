"""Fast, dependency-light self-test of the migration protocol + app + backend.

Runs against two real Redis processes (started by run_local.sh or pointed at
via QM_SELFTEST_SOURCE / QM_SELFTEST_TARGET) and starts two real quota HTTP
servers in threads on 127.0.0.1.  It exercises:

  * faithful list copy / reconcile fidelity;
  * staggered config reload while a concurrent hammer is hitting both apps;
  * the global barrier cutover under contention with zero transport errors;
  * exact reconstruction of each account's moving-window history from the
    allowed-deduction log against the migrated Redis list;
  * preservation of the ORIGINAL expiry for a short-window rule after move;
  * deterministic last-units race after cutover.

Run:  PYTHONPATH=/workspace/quota_migration:/workspace python3 -m qm.selftest
"""

from __future__ import annotations

import json
import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from http.server import ThreadingHTTPServer

from qm.config import AppConfig, RuleSpec
from qm.httpjson import HttpError, http_json
from qm.migration import model
from qm.migration.runner import MigrationOrchestrator, MigrationSpec
from qm.router import MigrationRouter
from qm.server import build_handler

TOKEN = "selftest-token"
SRC = os.environ.get("QM_SELFTEST_SOURCE", "redis://127.0.0.1:16379/0")
DST = os.environ.get("QM_SELFTEST_TARGET", "redis://127.0.0.1:16380/0")
PORT1 = int(os.environ.get("QM_SELFTEST_PORT1", "18091"))
PORT2 = int(os.environ.get("QM_SELFTEST_PORT2", "18092"))

RULES = {
    "collect": RuleSpec("collect", "COLLECT", 10, 60),
}
FAST_RULES = {
    "fast": RuleSpec("fast", "FAST", 5, 3),
}

PASS = 0
FAIL = 0


def check(name: str, ok: bool, detail: str = "") -> None:
    global PASS, FAIL
    if ok:
        PASS += 1
        print(f"  [PASS] {name} {detail}")
    else:
        FAIL += 1
        print(f"  [FAIL] {name} {detail}")


def start_app(port: int, uri: str, prefix: str, instance: str, *,
              tenant_id: str = "a", rules: dict | None = None):
    cfg = AppConfig(
        tenant_id=tenant_id,
        instance_id=instance,
        redis_uri=uri,
        key_prefix=prefix,
        listen_host="127.0.0.1",
        port=port,
        migration_token=TOKEN,
        rules=dict(rules or RULES),
    )
    router = MigrationRouter(cfg)
    handler = build_handler(router, TOKEN)
    httpd = ThreadingHTTPServer(("127.0.0.1", port), handler)
    httpd.daemon_threads = True
    t = threading.Thread(target=httpd.serve_forever, name=f"app-{port}", daemon=True)
    t.start()
    for _ in range(50):
        try:
            http_json("GET", f"http://127.0.0.1:{port}/healthz", timeout=2)
            break
        except HttpError:
            time.sleep(0.1)
    return httpd, router


def close_app(httpd, router) -> None:
    router.stop()
    httpd.shutdown()
    httpd.server_close()


def multiset_close(expected: list[float], actual: list[float], tol: float = 1e-6) -> bool:
    if len(expected) != len(actual):
        return False
    return all(abs(a - b) <= tol for a, b in zip(sorted(expected), sorted(actual)))


def short_window_expiry_test() -> None:
    """Migrate a 3-second-window rule mid-life and prove original expiry."""
    print("[selftest] short-window original-expiry preservation (tenant c)")
    src = model.make_client(SRC)
    dst = model.make_client(DST)
    url1 = f"http://127.0.0.1:{PORT1 + 2}"
    url2 = f"http://127.0.0.1:{PORT2 + 2}"
    httpd1, router1 = start_app(PORT1 + 2, SRC, "LIMITS_FS", "self-fast-a1",
                                tenant_id="c", rules=FAST_RULES)
    cfg2 = AppConfig(
        tenant_id="c", instance_id="self-fast-a2", redis_uri=SRC, key_prefix="LIMITS_FS",
        listen_host="127.0.0.1", port=PORT2 + 2, migration_token=TOKEN, rules=dict(FAST_RULES),
    )
    router2 = MigrationRouter(cfg2)
    handler2 = build_handler(router2, TOKEN)
    httpd2 = ThreadingHTTPServer(("127.0.0.1", PORT2 + 2), handler2)
    httpd2.daemon_threads = True
    threading.Thread(target=httpd2.serve_forever, daemon=True).start()
    try:
        http_json("GET", f"{url2}/healthz", timeout=5)
        rng = http_json("POST", f"{url1}/v1/quota/deduct",
                        {"account": "expire-demo", "rule": "fast", "units": 3})
        check("fast seed allowed", rng["allowed"] and rng["remaining"] == 2, f"remaining={rng['remaining']}")
        stamp = float(rng["stamp_s"])

        spec = MigrationSpec("c", SRC, DST, "LIMITS_FS", "LIMITS_FD", token=TOKEN, sync_interval=0.02)
        orch = MigrationOrchestrator(spec)
        runner = orch.start_sync()
        runner.wait_converged(timeout=5)
        http_json("POST", f"{url1}/admin/config",
                  {"redis_uri": DST, "key_prefix": "LIMITS_FD", "token": TOKEN}, token=TOKEN)
        time.sleep(0.2)
        http_json("POST", f"{url2}/admin/config",
                  {"redis_uri": DST, "key_prefix": "LIMITS_FD", "token": TOKEN}, token=TOKEN)
        orch.wait_for_apps_reloaded([url1, url2], target_prefix="LIMITS_FD", timeout=10)
        report = orch.cutover([url1, url2])
        check("fast migration cutover equal", report.final_equal)

        key = "LIMITS_FD:FAST/expire-demo/5/3/second"
        migrated = [float(x) for x in dst.lrange(key, 0, -1)]
        check("fast stamps copied with original values", multiset_close([stamp] * 3, migrated),
              f"migrated={migrated}")
        age = time.time() - stamp
        if age < 2.6:
            q = http_json("GET", f"{url1}/v1/quota/remaining?account=expire-demo&rule=fast")
            check("usage still occupies before original expiry", q["remaining"] == 2,
                  f"age={age:.2f} remaining={q['remaining']}")
        wait_to = stamp + 3.2 - time.time()
        if wait_to > 0:
            time.sleep(wait_to)
        q = http_json("GET", f"{url2}/v1/quota/remaining?account=expire-demo&rule=fast")
        check("migrated usage expires at original stamp+window", q["remaining"] == 5,
              f"remaining={q['remaining']} entries={q['entries']}")
    finally:
        close_app(httpd1, router1)
        close_app(httpd2, router2)


def main() -> int:
    print(f"[selftest] source={SRC} target={DST}")
    src = model.make_client(SRC)
    dst = model.make_client(DST)
    src.flushdb()
    dst.flushdb()

    url1 = f"http://127.0.0.1:{PORT1}"
    url2 = f"http://127.0.0.1:{PORT2}"
    httpd1, router1 = start_app(PORT1, SRC, "LIMITS", "self-app-a1")
    httpd2, router2 = start_app(PORT2, SRC, "LIMITS", "self-app-a2")
    try:
        # ---- seed existing usage ------------------------------------------------
        print("[selftest] seeding original tenant-A usage on source")
        seed7 = http_json("POST", f"{url1}/v1/quota/deduct",
                          {"account": "station-7", "rule": "collect", "units": 8})
        check("station-7 seed 8 allowed", seed7["allowed"] and seed7["remaining"] == 2,
              f"remaining={seed7['remaining']}")
        stamp7 = float(seed7["stamp_s"])

        # ---- background hammer across both instances ----------------------------
        hammer_records: list[dict] = []
        hammer_lock = threading.Lock()
        hammer_stop = threading.Event()

        def hammer_worker(wid: int) -> None:
            while not hammer_stop.is_set():
                url = url1 if (wid + int(time.time() * 1000)) % 2 == 0 else url2
                account = "station-7" if wid % 2 == 0 else "live"
                try:
                    if (wid + int(time.time())) % 3 == 0:
                        rec = http_json("GET", f"{url}/v1/quota/remaining?account={account}&rule=collect", timeout=10)
                        with hammer_lock:
                            hammer_records.append({"op": "query", "resp": rec, "url": url})
                    else:
                        units = 1 if account == "station-7" else ((wid % 3) + 1)
                        rec = http_json("POST", f"{url}/v1/quota/deduct",
                                        {"account": account, "rule": "collect", "units": units}, timeout=10)
                        with hammer_lock:
                            hammer_records.append({"op": "deduct", "resp": rec, "url": url, "units": units})
                except HttpError as exc:
                    with hammer_lock:
                        hammer_records.append({"op": "error", "error": str(exc), "url": url})

        hammer_threads = [threading.Thread(target=hammer_worker, args=(w,), daemon=True) for w in range(12)]
        for t in hammer_threads:
            t.start()

        # ---- migration: sync, staggered reload, cutover --------------------------
        spec = MigrationSpec("a", SRC, DST, "LIMITS", "LIMITS_A", token=TOKEN, sync_interval=0.05)
        orch = MigrationOrchestrator(spec)
        runner = orch.start_sync()
        converged = runner.wait_converged(timeout=10)
        check("sync converges before reload", converged)

        cfg1 = http_json("POST", f"{url1}/admin/config",
                          {"redis_uri": DST, "key_prefix": "LIMITS_A", "token": TOKEN}, token=TOKEN)
        check("reload app1 config", cfg1["changed"] and "key_prefix" in cfg1["changed"], str(cfg1.get("changed")))
        time.sleep(0.6)
        cfg2 = http_json("POST", f"{url2}/admin/config",
                         {"redis_uri": DST, "key_prefix": "LIMITS_A", "token": TOKEN}, token=TOKEN)
        check("reload app2 config", "key_prefix" in cfg2["changed"], str(cfg2.get("changed")))

        states = orch.wait_for_apps_reloaded([url1, url2], target_prefix="LIMITS_A", timeout=20)
        check("both apps report target prefix", all(s["config"]["key_prefix"] == "LIMITS_A" for s in states))
        # While syncing, authority must still be source even though configured=target.
        auth_ok = all(s["authority"]["phase"] == "syncing" and s["authority"]["prefix"] == "LIMITS" for s in states)
        check("reloaded apps still follow source authority during sync", auth_ok,
              json.dumps([s["authority"] for s in states], ensure_ascii=False))

        time.sleep(1.0)  # let the hammer cross the cutover moment
        report = orch.cutover([url1, url2])
        check("cutover final equality", report.final_equal,
              f"keys={len(report.comparison)} warnings={report.warnings}")
        check("both apps resumed", len(report.resume_acks) == 2 and all(a.get("resumed") for a in report.resume_acks))
        check("both barriers acked", len(report.barrier_acks) == 2 and all(a.get("barriered") for a in report.barrier_acks))

        # Let the hammer run a bit after cutover then stop it.
        time.sleep(3.0)
        hammer_stop.set()
        for t in hammer_threads:
            t.join(timeout=10)

        transport_errors = [r for r in hammer_records if r["op"] == "error"]
        bad_http = []
        for r in hammer_records:
            resp = r.get("resp")
            if resp is not None and resp.get("ok") is not True:
                bad_http.append(r)
        check("hammer had zero transport failures", not transport_errors,
              f"errors={transport_errors[:3]}")
        check("hammer responses all ok", not bad_http, f"bad={bad_http[:3]}")

        # ---- history reconciliation for every hammered account ------------------
        def expected_stamps(account: str) -> list[float]:
            stamps: list[float] = []
            if account == "station-7":
                stamps.extend([stamp7] * 8)
            for r in hammer_records:
                if r["op"] != "deduct":
                    continue
                resp = r["resp"]
                # hammer records don't carry account; infer via response echo
                if resp.get("account") != account:
                    continue
                if resp.get("allowed"):
                    stamps.extend([float(resp["stamp_s"])] * int(r.get("units", resp.get("units", 1))))
            return stamps

        for account in ("station-7", "live"):
            key = f"LIMITS_A:COLLECT/{account}/10/1/minute"
            actual = [float(x) for x in dst.lrange(key, 0, -1)]
            expected = expected_stamps(account)
            check(f"history exact match {account}", multiset_close(expected, actual),
                  f"expected={len(expected)} actual={len(actual)}")
            valid = [s for s in actual if s >= time.time() - 60]
            check(f"no over-quota {account}", len(valid) <= 10, f"valid={len(valid)}")

        # ---- deterministic last-units race on a fresh account -------------------
        # Seed 6 units post-cutover through the migrated target authority;
        # exactly 4 units remain, and a 24-thread burst must admit precisely 4.
        seed_race = http_json("POST", f"{url1}/v1/quota/deduct",
                              {"account": "race-final", "rule": "collect", "units": 6})
        check("race-final seed 6 allowed", seed_race["allowed"] and seed_race["remaining"] == 4,
              f"remaining={seed_race['remaining']}")
        rem = http_json("GET", f"{url1}/v1/quota/remaining?account=race-final&rule=collect")
        baseline = int(rem["remaining"])
        check("race baseline == 4", baseline == 4, f"baseline={baseline}")
        barrier = threading.Barrier(24)
        race_results: list[dict] = []
        rlock = threading.Lock()

        def racer(wid: int) -> None:
            barrier.wait()
            allowed = rejected = errors = 0
            for _ in range(10):
                url = url1 if wid % 2 == 0 else url2
                try:
                    rec = http_json("POST", f"{url}/v1/quota/deduct",
                                    {"account": "race-final", "rule": "collect", "units": 1}, timeout=10)
                    if rec["allowed"]:
                        allowed += 1
                    else:
                        rejected += 1
                except HttpError:
                    errors += 1
            with rlock:
                race_results.append({"w": wid, "allowed": allowed, "rejected": rejected, "errors": errors})

        with ThreadPoolExecutor(max_workers=24) as pool:
            list(pool.map(racer, range(24)))
        total_allowed = sum(r["allowed"] for r in race_results)
        total_rejected = sum(r["rejected"] for r in race_results)
        total_errors = sum(r["errors"] for r in race_results)
        check("race admits exactly the remaining units", total_allowed == baseline,
              f"baseline={baseline} allowed={total_allowed} rejected={total_rejected} errors={total_errors}")
        check("race had zero errors", total_errors == 0)
        after = http_json("GET", f"{url2}/v1/quota/remaining?account=race-final&rule=collect")
        check("final race-final fully used", after["remaining"] == 0 and after["used"] == 10,
              f"remaining={after['remaining']} used={after['used']}")

        # ---- source still holds original state (not destroyed by migration) ------
        src7 = src.lrange("LIMITS:COLLECT/station-7/10/1/minute", 0, -1)
        check("source original 8-unit history untouched by sync", len(src7) >= 8,
              f"source_len={len(src7)}")

    finally:
        close_app(httpd1, router1)
        close_app(httpd2, router2)

    short_window_expiry_test()

    print(f"\n[selftest] RESULT: {PASS} passed, {FAIL} failed")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
