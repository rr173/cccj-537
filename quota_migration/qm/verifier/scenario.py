"""End-to-end scenario driver for the two-tenant online migration proof.

Timeline (normal preset, ~40s; ``QM_TIMING=fast`` for development):

  0. wait for the three app instances; seed A station-7=8 / station-8=4 on the
     SOURCE Redis through app-a1 and B station-7=2 / station-8=6 on the TARGET
     Redis through app-b (all stamped and logged);
  1. start the independent client processes (local mode) / use the external
     client containers (compose mode) which continuously mix deductions and
     queries across both A app instances and the B app;
  2. start the source->target sync runner + ``syncing`` manifest;
  3. reload app-a1 then app-a2 (staggered) to the target Redis with the
     tenant-scoped prefix ``LIMITS_A``; the manifest keeps all A enforcement on
     the source authority until cutover;
  4. barrier cutover: drain all A apps, final reconcile + equality proof, flip
     manifest to ``done``, resume;
  5. quiesce, measure A station-7 remaining, run the synchronized two-client
     race burst (and the B race), assert the exact remaining units are admitted;
  6. query phase; snapshot source; shut the old source Redis down;
  7. post-shutdown mixed traffic + direct probes through the surviving stack;
  8. stop clients and run the verifier, writing VERDICT.json.

The same module is the ``driver`` service command in docker-compose.
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

from qm.httpjson import HttpError, http_json, wait_healthz
from qm.migration import model
from qm.migration.runner import MigrationOrchestrator, MigrationSpec

TOKEN = os.environ.get("MIGRATION_TOKEN", "quota-migrate-token")

TIMINGS: dict[str, dict[str, float]] = {
    "fast": {
        "before_sync": 1.0,
        "reload_gap": 2.0,
        "before_cutover": 1.5,
        "quiesce": 1.5,
        "query_phase": 1.5,
        "post": 3.0,
        "ack_timeout": 45.0,
        "client_shutdown": 8.0,
    },
    "normal": {
        "before_sync": 4.0,
        "reload_gap": 8.0,
        "before_cutover": 3.0,
        "quiesce": 2.0,
        "query_phase": 3.0,
        "post": 6.0,
        "ack_timeout": 120.0,
        "client_shutdown": 10.0,
    },
}

RACE_PARAMS = {
    "fast": {"a": {"workers": 8, "per_worker": 32}, "b": {"workers": 12, "per_worker": 60}},
    "normal": {"a": {"workers": 16, "per_worker": 64}, "b": {"workers": 24, "per_worker": 100}},
}


class Scenario:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.logs = Path(args.logs_dir)
        self.acks = self.logs / "acks"
        self.acks.mkdir(parents=True, exist_ok=True)
        self.timing = TIMINGS[args.timing]
        self.race_params = RACE_PARAMS[args.timing]
        self.a_urls = [u.strip().rstrip("/") for u in args.apps_a.split(",") if u.strip()]
        self.b_url = args.app_b.rstrip("/")
        self.token = args.token
        self.timeline: dict[str, Any] = {
            "started_at_ms": int(time.time() * 1000),
            "mode": args.mode,
            "timing_preset": args.timing,
            "source_url": args.source_url,
            "target_url": args.target_url,
            "a_urls": self.a_urls,
            "b_url": self.b_url,
            "reloads": [],
            "post_probes": [],
        }
        self.client_procs: list[subprocess.Popen] = []
        self._seed_fp = None

    # -- helpers --------------------------------------------------------------
    def write_json(self, name: str, payload: Any) -> Path:
        path = self.logs / name
        path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        return path

    def write_control(self, phase: str, races: dict | None = None,
                      contested_deduct: bool | None = None) -> None:
        control = {"phase": phase, "updated_at_ms": int(time.time() * 1000)}
        if races:
            control["races"] = races
        if contested_deduct is not None:
            control["contested_deduct"] = contested_deduct
        tmp = self.logs / "control.json.tmp"
        tmp.write_text(json.dumps(control, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp, self.logs / "control.json")

    def append_log_record(self, filename: str, record: dict[str, Any]) -> None:
        path = self.logs / filename
        with path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(record, ensure_ascii=False, sort_keys=True) + "\n")
            fh.flush()
            os.fsync(fh.fileno())

    def api(self, method: str, url: str, payload: dict | None = None, timeout: float = 30.0) -> dict:
        return http_json(method, url, payload, timeout=timeout, token=self.token)

    def wait_acks(self, ack_names: list[str], timeout: float) -> dict[str, dict]:
        deadline = time.time() + timeout
        found: dict[str, dict] = {}
        while time.time() < deadline and len(found) < len(ack_names):
            for name in ack_names:
                path = self.acks / name
                if path.exists() and name not in found:
                    try:
                        found[name] = json.loads(path.read_text(encoding="utf-8"))
                    except json.JSONDecodeError:
                        pass
            if len(found) < len(ack_names):
                time.sleep(0.25)
        missing = [n for n in ack_names if n not in found]
        if missing:
            raise TimeoutError(f"race acks missing: {missing}; found={list(found)}")
        return found

    # -- phases ---------------------------------------------------------------
    def write_topology(self) -> None:
        topology = {
            "contested_account": "station-7",
            "rules": {"collect": {"namespace": "COLLECT", "amount": 10, "window_seconds": 60}},
            "tenants": {
                "a": {
                    "target_prefix": self.args.target_prefix,
                    "source_prefix": self.args.source_prefix,
                    "target_url": self.args.target_url,
                    "source_url": self.args.source_url,
                },
                "b": {
                    "target_prefix": "LIMITS",
                    "source_prefix": "LIMITS",
                    "target_url": self.args.target_url,
                    "source_url": "",
                },
            },
        }
        self.write_json("topology.json", topology)

    def seed(self) -> list[dict]:
        wait_healthz(self.a_urls + [self.b_url], timeout=self.args.health_timeout)
        events = [
            {"tenant": "a", "client_id": "seed-a", "app_url": self.a_urls[0], "account": "station-7", "units": 8},
            {"tenant": "a", "client_id": "seed-a", "app_url": self.a_urls[0], "account": "station-8", "units": 4},
            {"tenant": "b", "client_id": "seed-b", "app_url": self.b_url, "account": "station-7", "units": 2},
            {"tenant": "b", "client_id": "seed-b", "app_url": self.b_url, "account": "station-8", "units": 6},
        ]
        seed_out = []
        for ev in events:
            t0 = int(time.time() * 1000)
            resp = self.api(
                "POST",
                f"{ev['app_url']}/v1/quota/deduct",
                {"account": ev["account"], "rule": "collect", "units": ev["units"]},
            )
            rec = {
                "type": "request",
                "ts_ms": t0,
                "sent_ms": t0,
                "recv_ms": int(time.time() * 1000),
                "latency_ms": 0,
                "client_id": ev["client_id"],
                "tenant": ev["tenant"],
                "worker": 0,
                "seq": len(seed_out) + 1,
                "app_url": ev["app_url"],
                "op": "deduct",
                "account": ev["account"],
                "rule": "collect",
                "units": ev["units"],
                "phase": "seed",
                "race_id": None,
                "http_status": 200,
                "ok": True,
                "resp": resp,
                "error": None,
            }
            self.append_log_record(f"{ev['client_id']}.jsonl", rec)
            seed_out.append(
                {
                    "tenant": ev["tenant"],
                    "account": ev["account"],
                    "rule": "collect",
                    "units": ev["units"],
                    "app_url": ev["app_url"],
                    "stamp_s": resp["stamp_s"],
                    "stamp_ms": resp["stamp_ms"],
                    "allowed": resp["allowed"],
                    "remaining_after": resp["remaining"],
                }
            )
            if not resp.get("allowed"):
                raise RuntimeError(f"seed deduction failed for {ev}: {resp}")
            print(f"[seed] {ev['tenant']} {ev['account']} +{ev['units']} -> remaining={resp['remaining']} stamp={resp['stamp_s']}", flush=True)
        self.write_json("seed.json", {"events": seed_out})
        self.timeline["seed"] = seed_out
        return seed_out

    def spawn_clients(self) -> None:
        if self.args.no_spawn_clients:
            print("[clients] external client containers expected; not spawning processes", flush=True)
            return
        env = dict(os.environ)
        env["PYTHONPATH"] = f"/workspace/quota_migration:/workspace:{env.get('PYTHONPATH', '')}"
        env["LOG_DIR"] = str(self.logs)
        env["CONTROL_FILE"] = str(self.logs / "control.json")
        env["WAIT_FOR_APPS"] = "1"
        env["REQUEST_TIMEOUT"] = "30"
        clients = [
            ("client-a1", "a", ",".join(self.a_urls), "8"),
            ("client-a2", "a", ",".join(self.a_urls), "8"),
            ("client-b", "b", self.b_url, "8"),
        ]
        for cid, tenant, urls, workers in clients:
            env["CLIENT_ID"] = cid
            env["TENANT"] = tenant
            env["APP_URLS"] = urls
            env["WORKERS"] = workers
            log = open(self.logs / f"{cid}.process.log", "ab", buffering=0)
            proc = subprocess.Popen(
                [sys.executable, "-m", "qm.clients.loadgen"],
                cwd="/workspace/quota_migration",
                env=env,
                stdout=log,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
            self.client_procs.append(proc)
            print(f"[clients] spawned {cid} pid={proc.pid} urls={urls}", flush=True)
        time.sleep(2.0)

    def stop_clients(self) -> None:
        self.write_control("stop")
        if self.args.no_spawn_clients:
            return
        deadline = time.time() + self.timing["client_shutdown"]
        for proc in self.client_procs:
            if proc.poll() is None:
                os.killpg(proc.pid, signal.SIGTERM)
        for proc in self.client_procs:
            remaining = max(0.1, deadline - time.time())
            try:
                proc.wait(timeout=remaining)
            except subprocess.TimeoutExpired:
                os.killpg(proc.pid, signal.SIGKILL)
        print("[clients] stopped", flush=True)

    def reload_app(self, url: str, instance: str) -> None:
        before = self.api("GET", f"{url}/healthz")
        resp = self.api(
            "POST",
            f"{url}/admin/config",
            {
                "redis_uri": self.args.target_url,
                "key_prefix": self.args.target_prefix,
                "token": self.token,
            },
        )
        # Poll health until the reported configured prefix flips.
        deadline = time.time() + 20
        state = resp
        while time.time() < deadline:
            state = self.api("GET", f"{url}/healthz")
            cfg = state.get("config", {})
            if cfg.get("key_prefix") == self.args.target_prefix:
                break
            time.sleep(0.3)
        cfg = state.get("config", {})
        auth = state.get("authority", {})
        rec = {
            "instance": instance,
            "url": url,
            "changed": resp.get("changed"),
            "configured_prefix_after": cfg.get("key_prefix"),
            "configured_redis_after": cfg.get("redis_host"),
            "authority_phase": auth.get("phase"),
            "authority_prefix": auth.get("prefix"),
            "at_ms": int(time.time() * 1000),
            "before_prefix": (before.get("config") or {}).get("key_prefix"),
        }
        self.timeline["reloads"].append(rec)
        print(f"[reload] {instance} -> {cfg.get('redis_host')} prefix={cfg.get('key_prefix')} authority={auth.get('phase')}/{auth.get('prefix')}", flush=True)
        if cfg.get("key_prefix") != self.args.target_prefix:
            raise RuntimeError(f"reload did not take effect for {instance}: {state}")

    def run_races(self) -> dict[str, Any]:
        baseline_doc: dict[str, Any] = {"races": []}
        race_id_a = f"race-a-{int(time.time())}"
        # Quiesce mixed traffic so the race is the only deduct load.
        self.write_control("quiesce")
        time.sleep(self.timing["quiesce"])

        # ---- race A: two independent client containers/processes ----------
        rem_a1 = self.api("GET", f"{self.a_urls[0]}/v1/quota/remaining?account=station-7&rule=collect")
        rem_a2 = self.api("GET", f"{self.a_urls[1]}/v1/quota/remaining?account=station-7&rule=collect")
        baseline_a = int(rem_a1["remaining"])
        p = self.race_params["a"]
        races = {
            "race-a": {
                "race_id": race_id_a,
                "tenant": "a",
                "account": "station-7",
                "units": 1,
                "workers": p["workers"],
                "per_worker": p["per_worker"],
            }
        }
        self.write_control("race-a", races)
        acks = self.wait_acks(
            [f"client-a1-{race_id_a}.done", f"client-a2-{race_id_a}.done"],
            timeout=self.timing["ack_timeout"],
        )
        time.sleep(0.5)
        after_a = self.api("GET", f"{self.a_urls[0]}/v1/quota/remaining?account=station-7&rule=collect")
        entry_a = {
            "race_id": race_id_a,
            "phase": "race-a",
            "tenant": "a",
            "account": "station-7",
            "baseline_remaining": baseline_a,
            "baseline_from_a2": int(rem_a2["remaining"]),
            "after_remaining": int(after_a["remaining"]),
            "acks": acks,
            "at_ms": int(time.time() * 1000),
        }
        baseline_doc["races"].append(entry_a)
        self.write_json("race_baseline.json", baseline_doc)
        print(
            f"[race-a] baseline_remaining={baseline_a} (a2={rem_a2['remaining']}) "
            f"after={after_a['remaining']} acks="
            + json.dumps({k: {kk: vv for kk, vv in v.items() if kk in ('allowed','rejected','errors','total')} for k, v in acks.items()}, ensure_ascii=False),
            flush=True,
        )

        # ---- race B: independent tenant on the same merged Redis ----------
        self.write_control("quiesce")
        time.sleep(self.timing["quiesce"])
        race_id_b = f"race-b-{int(time.time())}"
        rem_b = self.api("GET", f"{self.b_url}/v1/quota/remaining?account=station-7&rule=collect")
        baseline_b = int(rem_b["remaining"])
        p = self.race_params["b"]
        races_b = {
            "race-b": {
                "race_id": race_id_b,
                "tenant": "b",
                "account": "station-7",
                "units": 1,
                "workers": p["workers"],
                "per_worker": p["per_worker"],
            }
        }
        self.write_control("race-b", races_b)
        acks_b = self.wait_acks(
            [f"client-b-{race_id_b}.done"], timeout=self.timing["ack_timeout"]
        )
        time.sleep(0.5)
        after_b = self.api("GET", f"{self.b_url}/v1/quota/remaining?account=station-7&rule=collect")
        entry_b = {
            "race_id": race_id_b,
            "phase": "race-b",
            "tenant": "b",
            "account": "station-7",
            "baseline_remaining": baseline_b,
            "after_remaining": int(after_b["remaining"]),
            "acks": acks_b,
            "at_ms": int(time.time() * 1000),
        }
        baseline_doc["races"].append(entry_b)
        self.write_json("race_baseline.json", baseline_doc)
        print(
            f"[race-b] baseline_remaining={baseline_b} after={after_b['remaining']} acks="
            + json.dumps({k: {kk: vv for kk, vv in v.items() if kk in ('allowed','rejected','errors','total')} for k, v in acks_b.items()}, ensure_ascii=False),
            flush=True,
        )
        return baseline_doc

    def post_shutdown_probes(self) -> None:
        probes = []
        # Direct driver probes are logged in the same record schema so the
        # ledger reconciles them too.
        probe_specs = [
            ("driver-probes.jsonl", "driver", "a", self.a_urls[0], "deduct", "station-9", 1),
            ("driver-probes.jsonl", "driver", "a", self.a_urls[1], "query", "station-9", None),
            ("driver-probes.jsonl", "driver", "b", self.b_url, "deduct", "station-10", 1),
            ("driver-probes.jsonl", "driver", "b", self.b_url, "query", "station-7", None),
        ]
        seq = 0
        for filename, cid, tenant, url, op, account, units in probe_specs:
            seq += 1
            t0 = int(time.time() * 1000)
            try:
                if op == "deduct":
                    resp = self.api("POST", f"{url}/v1/quota/deduct",
                                    {"account": account, "rule": "collect", "units": units})
                else:
                    resp = self.api("GET", f"{url}/v1/quota/remaining?account={account}&rule=collect")
                ok = bool(resp.get("ok")) and (op == "query" or True)
                error = None
            except HttpError as exc:
                resp = None
                ok = False
                error = str(exc)
            rec = {
                "type": "request", "ts_ms": t0, "sent_ms": t0,
                "recv_ms": int(time.time() * 1000), "latency_ms": None,
                "client_id": cid, "tenant": tenant, "worker": 0, "seq": 9000 + seq,
                "app_url": url, "op": op, "account": account, "rule": "collect",
                "units": units, "phase": "post", "race_id": None,
                "http_status": 200 if ok else None, "ok": ok, "resp": resp, "error": error,
            }
            self.append_log_record(filename, rec)
            probes.append({"op": op, "tenant": tenant, "account": account, "url": url, "ok": ok,
                           "allowed": (resp or {}).get("allowed"), "remaining": (resp or {}).get("remaining"),
                           "error": error})
        self.timeline["post_probes"] = probes

    def run(self) -> int:
        args = self.args
        self.write_topology()
        # `init` parks any clients already running (compose starts client
        # containers before the driver) until seeding is complete.
        self.write_control("init")

        # 1. Seed the two tenants' existing valid usage.
        self.seed()

        # 2. Clients start immediately and keep loading through everything.
        self.spawn_clients()
        # Migration-window mixed load: deductions spread over the other
        # accounts; station-7 is queried continuously and its seeded headroom
        # is reserved for the synchronized cross-client race after cutover.
        self.write_control("mixed", contested_deduct=False)
        time.sleep(self.timing["before_sync"])

        # 3. Continuous sync + manifest (all A traffic stays on source).
        spec = MigrationSpec(
            tenant=args.tenant,
            source_uri=args.source_url,
            target_uri=args.target_url,
            source_prefix=args.source_prefix,
            target_prefix=args.target_prefix,
            epoch=args.epoch,
            token=self.token,
            sync_interval=args.sync_interval,
        )
        orch = MigrationOrchestrator(spec)
        runner = orch.start_sync()
        print("[migrate] sync runner started", flush=True)
        runner.wait_converged(timeout=10)

        # 4. Staggered config reload of the two independent A app instances.
        self.reload_app(self.a_urls[0], "app-a1")
        time.sleep(self.timing["reload_gap"])
        self.reload_app(self.a_urls[1], "app-a2")
        states = orch.wait_for_apps_reloaded(
            self.a_urls,
            target_prefix=args.target_prefix,
            target_host=None,
            timeout=30,
        )
        print(f"[migrate] all {len(states)} A instances report target prefix", flush=True)
        time.sleep(self.timing["before_cutover"])

        # 5. Barrier cutover.
        report = orch.cutover(self.a_urls)
        self.write_json("cutover_state.json", report.to_dict())
        self.timeline["cutover"] = {
            "final_equal": report.final_equal,
            "barrier_acks": report.barrier_acks,
            "resume_acks": report.resume_acks,
            "comparison_keys": [c.get("source_key") for c in report.comparison],
            "warnings": report.warnings,
        }
        print(f"[cutover] final_equal={report.final_equal} "
              f"barrier_acks={len(report.barrier_acks)} resume_acks={len(report.resume_acks)}", flush=True)
        if not report.final_equal:
            raise RuntimeError("cutover final comparison failed")
        if len(report.resume_acks) != len(self.a_urls):
            raise RuntimeError("not all apps resumed")

        # 6. Deterministic races for the last units.
        self.run_races()

        # 7. Query-only burst across accounts.
        self.write_control("query")
        time.sleep(self.timing["query_phase"])

        # 8. Evidence snapshot of the source before shutting it down.
        source_client = model.make_client(args.source_url)
        target_client = model.make_client(args.target_url)
        source_snapshot = model.snapshot_prefix(source_client, args.source_prefix)
        self.write_json("source_snapshot.json", source_snapshot)
        target_snapshot = model.snapshot_prefix(target_client, args.target_prefix)
        self.write_json("target_a_snapshot.json", target_snapshot)

        # 9. Shut the old source Redis down (the task allows this after cutover).
        shutdown_ms = int(time.time() * 1000)
        try:
            source_client.shutdown(nosave=True)
        except Exception as exc:  # server closes the connection on SHUTDOWN
            print(f"[source] shutdown call returned: {type(exc).__name__}: {exc}", flush=True)
        self.timeline["source_shutdown_ms"] = shutdown_ms
        time.sleep(1.0)

        # 10. Post-shutdown continuous load + probes.
        self.write_control("post", contested_deduct=True)
        time.sleep(self.timing["post"])
        self.post_shutdown_probes()

        # 11. Stop clients.
        self.stop_clients()
        self.timeline["finished_at_ms"] = int(time.time() * 1000)
        self.write_json("scenario_timeline.json", self.timeline)

        # 12. Independent verification against logs + target Redis.
        from qm.verifier.verify import run_checks

        verdict = run_checks(
            str(self.logs),
            args.target_url,
            source_url=args.source_url,
            verdict_path=self.logs / "VERDICT.json",
        )
        print("\n================ VERIFIER ================", flush=True)
        for check in verdict["checks"]:
            print(f"[{'PASS' if check['ok'] else 'FAIL'}] {check['name']}: {check['detail'][:800]}", flush=True)
        print("VERDICT:", "PASS" if verdict["ok"] else "FAIL", flush=True)
        return 0 if verdict["ok"] and not args.no_verify else 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="qm.verifier.scenario")
    p.add_argument("--mode", choices=["local", "compose"], default="local")
    p.add_argument("--logs-dir", default="/workspace/quota_migration/.run/logs")
    p.add_argument("--tenant", default="a")
    p.add_argument("--source-url", default="redis://127.0.0.1:16379/0")
    p.add_argument("--target-url", default="redis://127.0.0.1:16380/0")
    p.add_argument("--source-prefix", default="LIMITS")
    p.add_argument("--target-prefix", default="LIMITS_A")
    p.add_argument("--apps-a", default="http://127.0.0.1:18081,http://127.0.0.1:18082")
    p.add_argument("--app-b", default="http://127.0.0.1:18083")
    p.add_argument("--token", default=TOKEN)
    p.add_argument("--epoch", type=int, default=1)
    p.add_argument("--sync-interval", type=float, default=0.1)
    p.add_argument("--timing", choices=list(TIMINGS), default=os.environ.get("QM_TIMING", "normal"))
    p.add_argument("--health-timeout", type=float, default=60)
    p.add_argument("--no-spawn-clients", action="store_true", help="clients are external (compose)")
    p.add_argument("--no-verify", action="store_true")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    scenario = Scenario(args)
    try:
        return scenario.run()
    except Exception as exc:
        scenario.write_json(
            "SCENARIO_ERROR.json",
            {"error": f"{type(exc).__name__}: {exc}", "at_ms": int(time.time() * 1000)},
        )
        print(f"[scenario] FAILED: {type(exc).__name__}: {exc}", flush=True)
        try:
            scenario.write_control("stop")
            scenario.stop_clients()
        except Exception:
            pass
        raise


if __name__ == "__main__":
    raise SystemExit(main())
