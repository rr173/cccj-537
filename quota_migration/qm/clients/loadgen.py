"""Independent load-generator client container/process.

Runs many worker threads that continuously submit positive-integer deductions
and window-remaining queries against the quota app(s).  A control file (shared
on a Docker volume in the containerized topology, or a local path in the
process topology) drives phases:

    mixed   -> continuous deduct + query mix (exercised across reload/migration)
    query   -> queries only
    race-a  -> one synchronized high-concurrency deduct burst for tenant a
    race-b  -> one synchronized high-concurrency deduct burst for tenant b
    post    -> mixed after the old Redis has been shut down
    stop    -> exit

Every HTTP attempt is appended as one JSONL record (one file per client id)
including transport failures -- the verifier asserts the failure count is
zero.  The generator never retries a deduction (a timed-out deduct might have
been applied), so the log is a faithful history of what the client observed.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import signal
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

from qm.httpjson import HttpError, http_json

DEFAULT_TOKEN = "quota-migrate-token"


class ControlState:
    def __init__(self, path: str):
        self.path = Path(path)
        self._lock = threading.RLock()
        self._data: dict[str, Any] = {"phase": "mixed"}
        self._mtime = 0.0
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._watch, name="control-watch", daemon=True)
        self._thread.start()
        self._reload(force=True)

    def _watch(self) -> None:
        while not self._stop.wait(0.1):
            try:
                mtime = self.path.stat().st_mtime if self.path.exists() else 0.0
                if mtime != self._mtime:
                    self._reload()
            except OSError:
                pass

    def _reload(self, force: bool = False) -> None:
        try:
            if not self.path.exists():
                data = {"phase": "mixed"}
                mtime = 0.0
            else:
                mtime = self.path.stat().st_mtime
                data = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return
        with self._lock:
            if force or mtime != self._mtime:
                self._data = data
                self._mtime = mtime

    def get(self) -> dict[str, Any]:
        with self._lock:
            return json.loads(json.dumps(self._data))

    def wait_for_file(self, timeout: float = 180.0) -> bool:
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.path.exists():
                return True
            time.sleep(0.2)
        return self.path.exists()

    def stop_watching(self) -> None:
        self._stop.set()


class LoadClient:
    def __init__(
        self,
        client_id: str,
        tenant: str,
        app_urls: list[str],
        log_dir: str,
        control_file: str,
        workers: int = 8,
        timeout: float = 30.0,
        seed: int | None = None,
        wait_control: bool = False,
    ):
        self.client_id = client_id
        self.tenant = tenant
        self.app_urls = [u.rstrip("/") for u in app_urls]
        self.log_dir = Path(log_dir)
        self.acks_dir = self.log_dir / "acks"
        self.log_dir.mkdir(parents=True, exist_ok=True)
        self.acks_dir.mkdir(parents=True, exist_ok=True)
        self.log_path = self.log_dir / f"{client_id}.jsonl"
        self._file_lock = threading.Lock()
        self._seq = 0
        self._seq_lock = threading.Lock()
        self._url_counter = 0
        self._url_lock = threading.Lock()
        self.workers = workers
        self.timeout = timeout
        self.wait_control = wait_control
        self.rng = random.Random(seed if seed is not None else hash(client_id) & 0xFFFF)
        self.stop_event = threading.Event()
        self.control = ControlState(control_file)
        self._ran_races: set[str] = set()
        self._race_lock = threading.Lock()
        self._race_threads: list[threading.Thread] = []
        self._log_event(
            "client_start",
            {
                "client_id": client_id,
                "tenant": tenant,
                "app_urls": self.app_urls,
                "workers": workers,
                "pid": os.getpid(),
            },
        )

    # -- logging --------------------------------------------------------------
    def _next_seq(self) -> int:
        with self._seq_lock:
            self._seq += 1
            return self._seq

    def _log(self, record: dict[str, Any]) -> None:
        line = json.dumps(record, ensure_ascii=False, sort_keys=True)
        with self._file_lock:
            with self.log_path.open("a", encoding="utf-8") as fh:
                fh.write(line + "\n")
                fh.flush()
                os.fsync(fh.fileno())

    def _log_event(self, etype: str, extra: dict[str, Any]) -> None:
        self._log(
            {
                "type": etype,
                "ts_ms": int(time.time() * 1000),
                "client_id": self.client_id,
                "tenant": self.tenant,
                **extra,
            }
        )

    # -- HTTP -----------------------------------------------------------------
    def _pick_url(self) -> str:
        with self._url_lock:
            url = self.app_urls[self._url_counter % len(self.app_urls)]
            self._url_counter += 1
            return url

    def call(
        self,
        op: str,
        account: str,
        rule: str = "collect",
        units: int = 1,
        phase: str = "mixed",
        race_id: str | None = None,
        worker: int = -1,
    ) -> dict[str, Any]:
        seq = self._next_seq()
        url = self._pick_url()
        sent_ms = int(time.time() * 1000)
        record: dict[str, Any] = {
            "type": "request",
            "ts_ms": sent_ms,
            "sent_ms": sent_ms,
            "recv_ms": None,
            "latency_ms": None,
            "client_id": self.client_id,
            "tenant": self.tenant,
            "worker": worker,
            "seq": seq,
            "app_url": url,
            "op": op,
            "account": account,
            "rule": rule,
            "units": units if op == "deduct" else None,
            "phase": phase,
            "race_id": race_id,
            "http_status": None,
            "ok": False,
            "resp": None,
            "error": None,
        }
        try:
            if op == "deduct":
                body = json.dumps(
                    {"account": account, "rule": rule, "units": units}
                ).encode("utf-8")
                req = urllib.request.Request(
                    f"{url}/v1/quota/deduct",
                    data=body,
                    headers={"Content-Type": "application/json", "Accept": "application/json"},
                    method="POST",
                )
            else:
                qs = f"account={urllib.parse.quote(account)}&rule={urllib.parse.quote(rule)}"
                req = urllib.request.Request(
                    f"{url}/v1/quota/remaining?{qs}",
                    headers={"Accept": "application/json"},
                    method="GET",
                )
            t0 = time.monotonic()
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                raw = resp.read().decode("utf-8")
                status = resp.status
            latency = int((time.monotonic() - t0) * 1000)
            payload = json.loads(raw) if raw else {}
            recv_ms = int(time.time() * 1000)
            record.update(
                http_status=status,
                ok=bool(status == 200 and payload.get("ok") is True),
                resp=payload,
                recv_ms=recv_ms,
                latency_ms=latency,
            )
        except urllib.error.HTTPError as exc:
            body = exc.read().decode("utf-8", errors="replace")
            record.update(
                http_status=exc.code,
                recv_ms=int(time.time() * 1000),
                latency_ms=int((time.monotonic() - t0) * 1000),
                error=f"HTTPError {exc.code}: {body[:200]}",
            )
        except (urllib.error.URLError, TimeoutError, OSError, json.JSONDecodeError) as exc:
            record.update(
                recv_ms=int(time.time() * 1000),
                latency_ms=int((time.monotonic() - t0) * 1000),
                error=f"{type(exc).__name__}: {exc}",
            )
        self._log(record)
        return record

    # -- workloads ------------------------------------------------------------
    def _pick_account(self, r: random.Random) -> str:
        # station-7 is the contested same-named account for both tenants.
        return r.choices(
            ["station-7", "station-8", "station-9", "station-10"],
            weights=[0.55, 0.22, 0.13, 0.10],
        )[0]

    def _pick_deduct_account(self, r: random.Random, ctrl: dict[str, Any]) -> str:
        # During the migration window the orchestrator may reserve the
        # contested account's seeded headroom for the synchronized race burst;
        # mixed deductions then spread over the other accounts while queries
        # still cover station-7.
        if ctrl.get("contested_deduct", True):
            return self._pick_account(r)
        return r.choices(
            ["station-8", "station-9", "station-10"],
            weights=[0.45, 0.33, 0.22],
        )[0]

    def _mixed_once(self, worker: int, phase: str, ctrl: dict[str, Any]) -> None:
        r = self.rng
        if r.random() < 0.52:
            account = self._pick_deduct_account(r, ctrl)
            units = r.choices([1, 2, 3], weights=[0.82, 0.13, 0.05])[0]
            self.call("deduct", account, units=units, phase=phase, worker=worker)
        else:
            account = self._pick_account(r)
            self.call("query", account, phase=phase, worker=worker)

    def _query_once(self, worker: int, phase: str) -> None:
        self.call("query", self._pick_account(self.rng), phase=phase, worker=worker)

    def _worker_loop(self, worker: int) -> None:
        while not self.stop_event.is_set():
            ctrl = self.control.get()
            phase = ctrl.get("phase", "mixed")
            if phase == "stop":
                self.stop_event.set()
                return
            if phase == "init":
                # Driver is seeding / preparing; stay idle and issue no traffic.
                self.stop_event.wait(0.1)
                continue
            if phase.startswith("race-"):
                # During a race phase the burst is run by the dedicated race
                # runner; long-lived workers only issue queries.
                self._query_once(worker, phase)
                self.stop_event.wait(0.02 + self.rng.random() * 0.03)
            elif phase in ("query", "quiesce"):
                self._query_once(worker, phase)
                self.stop_event.wait(0.01 + self.rng.random() * 0.02)
            elif phase == "post":
                if self.rng.random() < 0.6:
                    self._mixed_once(worker, phase, ctrl)
                else:
                    self._query_once(worker, phase)
                self.stop_event.wait(0.005 + self.rng.random() * 0.015)
            else:  # mixed
                self._mixed_once(worker, phase, ctrl)
                self.stop_event.wait(0.002 + self.rng.random() * 0.012)

    # -- race burst -----------------------------------------------------------
    def _maybe_start_race(self, ctrl: dict[str, Any]) -> None:
        phase = ctrl.get("phase", "mixed")
        if not phase.startswith("race-"):
            return
        races = ctrl.get("races", {}) or {}
        spec = races.get(phase)
        if not spec:
            return
        race_id = str(spec.get("race_id", phase))
        if str(spec.get("tenant", self.tenant)) != self.tenant:
            return
        with self._race_lock:
            if race_id in self._ran_races:
                return
            self._ran_races.add(race_id)
        t = threading.Thread(
            target=self._run_race,
            name=f"race-{self.client_id}-{race_id}",
            args=(phase, race_id, spec),
            daemon=True,
        )
        t.start()
        self._race_threads.append(t)

    def _run_race(self, phase: str, race_id: str, spec: dict[str, Any]) -> None:
        account = str(spec.get("account", "station-7"))
        units = int(spec.get("units", 1))
        race_workers = int(spec.get("workers", 16))
        per_worker = int(spec.get("per_worker", 64))
        barrier = threading.Barrier(race_workers)
        counts = {"allowed": 0, "rejected": 0, "errors": 0, "other": 0}
        count_lock = threading.Lock()
        self._log_event(
            "race_start",
            {
                "phase": phase,
                "race_id": race_id,
                "account": account,
                "units": units,
                "race_workers": race_workers,
                "per_worker": per_worker,
                "total": race_workers * per_worker,
            },
        )

        def racer(wid: int) -> None:
            barrier.wait()
            for i in range(per_worker):
                rec = self.call(
                    "deduct",
                    account,
                    units=units,
                    phase=phase,
                    race_id=race_id,
                    worker=1000 + wid,
                )
                with count_lock:
                    if rec["error"] or rec["http_status"] != 200:
                        counts["errors"] += 1
                    elif rec["resp"] and rec["resp"].get("allowed") is True:
                        counts["allowed"] += 1
                    elif rec["resp"] and rec["resp"].get("allowed") is False:
                        counts["rejected"] += 1
                    else:
                        counts["other"] += 1

        threads = [threading.Thread(target=racer, args=(w,), daemon=True) for w in range(race_workers)]
        t0 = time.time()
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        duration_ms = int((time.time() - t0) * 1000)
        summary = {
            "type": "race_done",
            "ts_ms": int(time.time() * 1000),
            "client_id": self.client_id,
            "tenant": self.tenant,
            "phase": phase,
            "race_id": race_id,
            "account": account,
            "duration_ms": duration_ms,
            **counts,
        }
        self._log(summary)
        ack_path = self.acks_dir / f"{self.client_id}-{race_id}.done"
        ack_path.write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")

    # -- lifecycle ------------------------------------------------------------
    def wait_for_apps(self, timeout: float = 60.0) -> None:
        deadline = time.time() + timeout
        ready: set[str] = set()
        while time.time() < deadline and not self.stop_event.is_set():
            for url in self.app_urls:
                if url in ready:
                    continue
                try:
                    state = http_json("GET", f"{url}/healthz", timeout=3)
                    if state.get("ok"):
                        ready.add(url)
                        self._log_event("apps_ready", {"url": url})
                except Exception:
                    pass
            if len(ready) == len(self.app_urls):
                return
            time.sleep(0.5)
        self._log_event("apps_wait_timeout", {"timeout": timeout, "ready": sorted(ready)})

    def run(self) -> int:
        if self.wait_control:
            # Container topology: the driver writes the control file (and the
            # initial `init` phase) after the client containers have started,
            # so block until the orchestrator is ready.
            if not self.control.wait_for_file(timeout=float(os.environ.get("CONTROL_WAIT_TIMEOUT", "180"))):
                self._log_event("control_wait_timeout", {"control_file": str(self.control.path)})
                return 2
        # Control watcher drives race starts from the main loop thread.
        threads = [
            threading.Thread(target=self._worker_loop, args=(w,), name=f"mix-{w}", daemon=True)
            for w in range(self.workers)
        ]
        for t in threads:
            t.start()

        def _signal(signum, frame):  # noqa: ANN001
            self.stop_event.set()

        try:
            signal.signal(signal.SIGTERM, _signal)
            signal.signal(signal.SIGINT, _signal)
        except (ValueError, AttributeError):
            pass

        while not self.stop_event.is_set():
            ctrl = self.control.get()
            phase = ctrl.get("phase", "mixed")
            if phase == "stop":
                self.stop_event.set()
                break
            self._maybe_start_race(ctrl)
            # Keep process alive; race threads are daemons.
            self.stop_event.wait(0.2)

        # Give workers a moment to finish in-flight requests.
        deadline = time.time() + 10
        for t in threads:
            remaining = max(0.1, deadline - time.time())
            t.join(timeout=remaining)
        for t in self._race_threads:
            t.join(timeout=30)
        self.control.stop_watching()
        self._log_event("client_stop", {})
        return 0


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="qm.clients.loadgen")
    p.add_argument("--client-id", default=os.environ.get("CLIENT_ID", "client-1"))
    p.add_argument("--tenant", default=os.environ.get("TENANT", "a"))
    p.add_argument(
        "--app-urls",
        default=os.environ.get("APP_URLS", "http://127.0.0.1:18081,http://127.0.0.1:18082"),
    )
    p.add_argument("--log-dir", default=os.environ.get("LOG_DIR", "/workspace/quota_migration/.run/logs"))
    p.add_argument(
        "--control-file",
        default=os.environ.get(
            "CONTROL_FILE", "/workspace/quota_migration/.run/logs/control.json"
        ),
    )
    p.add_argument("--workers", type=int, default=int(os.environ.get("WORKERS", "8")))
    p.add_argument("--timeout", type=float, default=float(os.environ.get("REQUEST_TIMEOUT", "30")))
    p.add_argument("--seed", type=int, default=None)
    p.add_argument("--wait-control", action="store_true",
                   default=os.environ.get("WAIT_FOR_CONTROL", "0") in ("1", "true", "TRUE"))
    args = p.parse_args(argv)

    urls = [u.strip() for u in args.app_urls.split(",") if u.strip()]
    client = LoadClient(
        client_id=args.client_id,
        tenant=args.tenant,
        app_urls=urls,
        log_dir=args.log_dir,
        control_file=args.control_file,
        workers=args.workers,
        timeout=args.timeout,
        seed=args.seed,
        wait_control=args.wait_control,
    )
    if os.environ.get("WAIT_FOR_APPS", "1") == "1":
        client.wait_for_apps(timeout=float(os.environ.get("APP_WAIT_TIMEOUT", "60")))
    return client.run()


if __name__ == "__main__":
    raise SystemExit(main())
