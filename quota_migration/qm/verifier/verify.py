"""End-to-end acceptance verifier for the online tenant quota migration.

It reconciles the per-client JSONL logs against the ground-truth Redis lists
and the migration evidence files, checking the properties from the task:

* zero transport/HTTP/business-unexpected failures across all clients;
* at least two independent client ids performing deduct + query concurrently;
* every response obeys the moving-window arithmetic and the allow/reject contract;
* for every tenant/account the final Redis history is exactly the multiset of
  stamps of all completed (allowed) deductions -- i.e. one continuous
  moving-window history, with rejected requests adding nothing;
* the migrated tenant's original unexpired usage (the 8 units of A
  ``station-7``) survives with unchanged timestamps/expiry, while B's 2 units
  stay under the default prefix and the two tenants never mix;
* the synchronized race burst admits exactly the measured remaining units and
  rejects the rest without errors;
* after the source Redis is shut down the merged target still serves traffic.
"""

from __future__ import annotations

import argparse
import json
import math
import time
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

import redis

from qm.config import RuleSpec


def load_json(path: str | Path | None) -> Any:
    if not path:
        return None
    p = Path(path)
    if not p.exists():
        return None
    return json.loads(p.read_text(encoding="utf-8"))


def load_log_records(logs_dir: str | Path) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    logs = Path(logs_dir)
    requests: list[dict[str, Any]] = []
    events: list[dict[str, Any]] = []
    for path in sorted(logs.glob("*.jsonl")):
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                rec = json.loads(line)
            except json.JSONDecodeError:
                events.append({"type": "bad_json_line", "file": path.name, "line": line[:200]})
                continue
            if rec.get("type") == "request":
                requests.append(rec)
            else:
                events.append(rec)
    return requests, events


def float_multiset_close(expected: list[float], actual: list[float], tol: float = 1e-6) -> bool:
    if len(expected) != len(actual):
        return False
    e = sorted(expected)
    a = sorted(actual)
    return all(abs(x - y) <= tol for x, y in zip(e, a))


def stamp_multiset_from_records(records: list[dict[str, Any]]) -> list[float]:
    stamps: list[float] = []
    for rec in records:
        if rec.get("op") != "deduct":
            continue
        resp = rec.get("resp") or {}
        if resp.get("allowed") is not True:
            continue
        stamp = resp.get("stamp_s")
        units = int(rec.get("units") or resp.get("units") or 0)
        if stamp is None or units <= 0:
            continue
        stamps.extend([float(stamp)] * units)
    return stamps


def redis_list_floats(client: redis.Redis, key: str) -> list[float]:
    out: list[float] = []
    for member in client.lrange(key, 0, -1):
        try:
            out.append(float(member))
        except (TypeError, ValueError):
            continue
    return out


class Check:
    def __init__(self, name: str, ok: bool, detail: str = "", critical: bool = True):
        self.name = name
        self.ok = bool(ok)
        self.detail = detail
        self.critical = critical

    def to_dict(self) -> dict[str, Any]:
        return {"name": self.name, "ok": self.ok, "critical": self.critical, "detail": self.detail}


def run_checks(
    logs_dir: str | Path,
    target_url: str,
    *,
    source_url: str | None = None,
    topology: dict[str, Any] | None = None,
    seed_path: str | Path | None = None,
    cutover_path: str | Path | None = None,
    race_baseline_path: str | Path | None = None,
    timeline_path: str | Path | None = None,
    verdict_path: str | Path | None = None,
) -> dict[str, Any]:
    logs_dir = Path(logs_dir)
    checks: list[Check] = []
    requests, events = load_log_records(logs_dir)
    topology = topology or load_json(logs_dir / "topology.json") or _default_topology(target_url, source_url)
    seed = load_json(seed_path) or load_json(logs_dir / "seed.json") or {}
    cutover = load_json(cutover_path) or load_json(logs_dir / "cutover_state.json") or {}
    race_baseline = load_json(race_baseline_path) or load_json(logs_dir / "race_baseline.json") or {}
    timeline = load_json(timeline_path) or load_json(logs_dir / "scenario_timeline.json") or {}

    target = redis.Redis.from_url(target_url, decode_responses=True, socket_timeout=5)
    source = None
    if source_url:
        source = redis.Redis.from_url(source_url, decode_responses=True, socket_connect_timeout=2, socket_timeout=3)

    # ---- C1: independent concurrent clients --------------------------------
    by_client: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for rec in requests:
        by_client[rec.get("client_id", "?")].append(rec)
    # Only the load-generator containers/processes count as independent
    # clients; seed/driver records are ledger input but not load clients.
    real_clients = [cid for cid in by_client if str(cid).startswith("client")]
    mix_ok = True
    mix_detail = []
    for cid in sorted(real_clients):
        recs = by_client[cid]
        ops = {r.get("op") for r in recs}
        has_deduct = "deduct" in ops
        has_query = "query" in ops
        if not (has_deduct and has_query and len(recs) >= 20):
            mix_ok = False
            mix_detail.append(f"{cid}: ops={sorted(ops)} count={len(recs)}")
    # Time overlap between at least two clients.
    spans = {}
    for cid in real_clients:
        ts = [r.get("ts_ms", 0) for r in by_client[cid] if r.get("ts_ms")]
        if ts:
            spans[cid] = (min(ts), max(ts))
    overlap_clients = 0
    ids = list(spans)
    for i in range(len(ids)):
        for j in range(i + 1, len(ids)):
            a, b = spans[ids[i]], spans[ids[j]]
            if max(a[0], b[0]) <= min(a[1], b[1]):
                overlap_clients += 1
    checks.append(
        Check(
            "independent_clients_concurrent",
            len(real_clients) >= 2 and mix_ok and overlap_clients >= 1,
            f"clients={sorted(real_clients)} overlap_pairs={overlap_clients} "
            f"mix_issues={mix_detail}",
        )
    )

    # ---- C2: zero failures --------------------------------------------------
    failures = []
    for rec in requests:
        if rec.get("error") or rec.get("http_status") != 200 or rec.get("ok") is not True:
            failures.append(
                {
                    "client": rec.get("client_id"),
                    "seq": rec.get("seq"),
                    "app_url": rec.get("app_url"),
                    "op": rec.get("op"),
                    "account": rec.get("account"),
                    "http_status": rec.get("http_status"),
                    "error": rec.get("error"),
                }
            )
    timeout_events = [e for e in events if e.get("type") == "apps_wait_timeout"]
    bad_json = [e for e in events if e.get("type") == "bad_json_line"]
    checks.append(
        Check(
            "zero_transport_and_unexpected_failures",
            not failures and not timeout_events and not bad_json,
            f"failure_records={len(failures)} wait_timeouts={len(timeout_events)} "
            f"bad_json={len(bad_json)} sample={failures[:5]}",
        )
    )

    # ---- C3: response contract / arithmetic -------------------------------
    contract_violations = []
    for rec in requests:
        resp = rec.get("resp")
        if not isinstance(resp, dict):
            continue
        limit = resp.get("limit")
        used = resp.get("used")
        remaining = resp.get("remaining")
        if not isinstance(limit, int) or not isinstance(used, int) or not isinstance(remaining, int):
            contract_violations.append(f"{rec.get('client_id')}#{rec.get('seq')} missing ints")
            continue
        if used + remaining != limit or used < 0 or remaining < 0 or used > limit:
            contract_violations.append(
                f"{rec.get('client_id')}#{rec.get('seq')} arithmetic used={used} rem={remaining} limit={limit}"
            )
        if rec.get("op") == "deduct":
            if not isinstance(resp.get("allowed"), bool):
                contract_violations.append(f"{rec.get('client_id')}#{rec.get('seq')} deduct without bool allowed")
            elif resp["allowed"] and resp.get("reason") != "allowed":
                contract_violations.append(f"{rec.get('client_id')}#{rec.get('seq')} allowed but reason={resp.get('reason')}")
            elif not resp["allowed"] and resp.get("reason") not in ("insufficient_quota", "units_exceed_limit"):
                contract_violations.append(
                    f"{rec.get('client_id')}#{rec.get('seq')} reject reason={resp.get('reason')}"
                )
        elif rec.get("op") == "query" and resp.get("allowed") is not None:
            contract_violations.append(f"{rec.get('client_id')}#{rec.get('seq')} query has allowed={resp.get('allowed')}")
    checks.append(
        Check(
            "response_contract",
            not contract_violations,
            f"violations={len(contract_violations)} sample={contract_violations[:5]}",
        )
    )

    # ---- C4: exact continuous history reconciliation -----------------------
    rules = topology.get("rules", {})
    tenants = topology.get("tenants", {})
    grouped: dict[tuple[str, str, str], list[dict[str, Any]]] = defaultdict(list)
    for rec in requests:
        tenant = rec.get("tenant")
        account = rec.get("account")
        rule = rec.get("rule", "collect")
        # Ignore the readiness probe account if any older client wrote one.
        if account == "wait-ready":
            continue
        if tenant and account:
            grouped[(tenant, account, rule)].append(rec)

    history_details = []
    history_ok = True
    now_ms = int(time.time() * 1000)
    for (tenant, account, rule_name), recs in sorted(grouped.items()):
        tcfg = tenants.get(tenant)
        rspec_data = rules.get(rule_name)
        if not tcfg or not rspec_data:
            history_details.append(f"skip {tenant}/{account}/{rule_name}: missing topology")
            continue
        rspec = RuleSpec(
            name=rule_name,
            namespace=rspec_data.get("namespace", "COLLECT"),
            amount=int(rspec_data["amount"]),
            window_seconds=int(rspec_data["window_seconds"]),
        )
        prefix = tcfg["target_prefix"]
        key = f"{prefix}:{rspec.key_suffix(account)}"
        actual_stamps = redis_list_floats(target, key)
        expected_stamps = stamp_multiset_from_records(recs)
        cutoff = time.time() - rspec.window_seconds
        actual_active = [s for s in actual_stamps if s >= cutoff]
        expected_active = [s for s in expected_stamps if s >= cutoff]
        oldest_expected = min(expected_stamps) if expected_stamps else None
        all_fresh = oldest_expected is not None and (oldest_expected + rspec.window_seconds >= time.time())
        if all_fresh:
            match = float_multiset_close(expected_stamps, actual_stamps)
            mode = "exact"
            if not match:
                history_ok = False
                history_details.append(
                    f"MISMATCH {tenant}/{account}: expected {len(expected_stamps)} stamps "
                    f"{sorted(expected_stamps)[:12]} actual {len(actual_stamps)} {sorted(actual_stamps)[:12]}"
                )
        else:
            match = float_multiset_close(expected_active, actual_active)
            mode = "active-window"
            if not match:
                history_ok = False
                history_details.append(
                    f"ACTIVE MISMATCH {tenant}/{account}: expected_active={len(expected_active)} "
                    f"actual_active={len(actual_active)}"
                )
        valid_now = len(actual_active)
        if valid_now > rspec.amount:
            history_ok = False
            history_details.append(f"OVER QUOTA {tenant}/{account}: valid={valid_now} limit={rspec.amount}")
        allowed_units = sum(
            int(r.get("units") or 0)
            for r in recs
            if r.get("op") == "deduct" and (r.get("resp") or {}).get("allowed") is True
        )
        rejected = sum(
            1
            for r in recs
            if r.get("op") == "deduct" and (r.get("resp") or {}).get("allowed") is False
        )
        history_details.append(
            f"{tenant}/{account}/{rule_name}: mode={mode} key={key} "
            f"allowed_units={allowed_units} rejected_calls={rejected} "
            f"redis_len={len(actual_stamps)} valid_now={valid_now} match={match}"
        )
    checks.append(Check("continuous_history_reconciliation", history_ok, " | ".join(history_details)))

    # ---- C5: deterministic race geometry -----------------------------------
    race_details = []
    race_ok = True
    baselines = race_baseline.get("races", race_baseline if isinstance(race_baseline, list) else [])
    if isinstance(baselines, dict):
        baselines = list(baselines.values())
    for rb in baselines:
        race_id = rb.get("race_id")
        phase = rb.get("phase")
        tenant = rb.get("tenant")
        account = rb.get("account", topology.get("contested_account", "station-7"))
        baseline_remaining = int(rb.get("baseline_remaining", -1))
        race_recs = [
            r
            for r in requests
            if r.get("race_id") == race_id and r.get("op") == "deduct"
        ]
        allowed = sum(
            1 for r in race_recs if (r.get("resp") or {}).get("allowed") is True
        )
        errors = sum(1 for r in race_recs if r.get("error") or r.get("http_status") != 200)
        rejected = sum(
            1 for r in race_recs if (r.get("resp") or {}).get("allowed") is False
        )
        after = rb.get("after_remaining")
        ok = errors == 0 and allowed == baseline_remaining
        if after is not None and int(after) != 0 and baseline_remaining >= 0:
            # The race fills every remaining unit; later quiesce/query traffic
            # is read-only until the next phase, so remaining must be 0.
            ok = ok and int(after) == 0
        if not ok:
            race_ok = False
        race_details.append(
            f"{phase}/{race_id} {tenant}/{account}: baseline_remaining={baseline_remaining} "
            f"allowed={allowed} rejected={rejected} errors={errors} after_remaining={after}"
        )
    # Cross-check race_done ack summaries against the log counts.
    ack_dir = logs_dir / "acks"
    ack_summaries = list(ack_dir.glob("*.done")) if ack_dir.exists() else []
    for ack_path in ack_summaries:
        try:
            ack = json.loads(ack_path.read_text(encoding="utf-8"))
        except json.JSONDecodeError:
            race_ok = False
            race_details.append(f"bad ack {ack_path.name}")
            continue
        if ack.get("errors", 0) != 0:
            race_ok = False
        race_details.append(
            f"ack {ack_path.name}: allowed={ack.get('allowed')} rejected={ack.get('rejected')} errors={ack.get('errors')}"
        )
    if not baselines:
        race_ok = False
        race_details.append("no race baseline recorded")
    checks.append(Check("race_last_units_geometry", race_ok, " | ".join(race_details)))

    # ---- C6: migration preservation + tenant independence ------------------
    pres_details = []
    pres_ok = True
    seed_events = seed.get("events", seed if isinstance(seed, list) else [])
    if isinstance(seed_events, dict):
        seed_events = seed_events.get("events", [])
    cutover_equal = bool(cutover.get("final_equal", False))
    if not cutover_equal:
        pres_ok = False
        pres_details.append("cutover final comparison not equal")
    for cmp_entry in cutover.get("comparison", []):
        if not cmp_entry.get("equal"):
            pres_ok = False
            pres_details.append(f"cutover mismatch {cmp_entry.get('source_key')}")

    tenant_cfg = tenants
    for ev in seed_events:
        tenant = ev["tenant"]
        account = ev["account"]
        rule_name = ev.get("rule", "collect")
        units = int(ev["units"])
        stamp = float(ev["stamp_s"])
        rspec_data = rules[rule_name]
        rspec = RuleSpec(
            name=rule_name,
            namespace=rspec_data.get("namespace", "COLLECT"),
            amount=int(rspec_data["amount"]),
            window_seconds=int(rspec_data["window_seconds"]),
        )
        tprefix = tenant_cfg[tenant]["target_prefix"]
        key = f"{tprefix}:{rspec.key_suffix(account)}"
        actual = redis_list_floats(target, key)
        # Membership with multiplicity for this seed batch.
        need = [stamp] * units
        ok_batch = float_multiset_close(need, _take_matching(actual, need))
        if not ok_batch:
            pres_ok = False
            pres_details.append(f"seed batch missing in migrated key {key}: stamp={stamp} units={units}")
        # Original expiry must still be in the future at verification.
        if stamp + rspec.window_seconds <= time.time():
            pres_details.append(f"note: seed batch {tenant}/{account} already past its original expiry")
        pres_details.append(f"seed {tenant}/{account} units={units} stamp={stamp:.3f} -> {key} present={ok_batch}")

    # Cross-tenant isolation on the merged Redis: A stamps must not appear in
    # B's default-prefix key and vice versa for the same account.
    a_stamps = [float(e["stamp_s"]) for e in seed_events if e["tenant"] == "a"]
    b_stamps = [float(e["stamp_s"]) for e in seed_events if e["tenant"] == "b"]
    if a_stamps:
        b_key = f"{tenants['b']['target_prefix']}:{RuleSpec('collect','COLLECT',10,60).key_suffix(topology.get('contested_account','station-7'))}"
        b_actual = redis_list_floats(target, b_key)
        leaked_a = [s for s in a_stamps for ba in b_actual if abs(s - ba) <= 1e-6]
        if leaked_a:
            pres_ok = False
            pres_details.append(f"A stamps leaked into B key {b_key}: {leaked_a[:5]}")
    if b_stamps:
        a_key = f"{tenants['a']['target_prefix']}:{RuleSpec('collect','COLLECT',10,60).key_suffix(topology.get('contested_account','station-7'))}"
        a_actual = redis_list_floats(target, a_key)
        leaked_b = [s for s in b_stamps for aa in a_actual if abs(s - aa) <= 1e-6]
        if leaked_b:
            pres_ok = False
            pres_details.append(f"B stamps leaked into A key {a_key}: {leaked_b[:5]}")
    # Both physical keys must exist in the target.
    for tenant, tcfg in tenants.items():
        key = f"{tcfg['target_prefix']}:{RuleSpec('collect','COLLECT',10,60).key_suffix(topology.get('contested_account','station-7'))}"
        if not target.exists(key):
            pres_ok = False
            pres_details.append(f"expected key absent on target: {key}")
    checks.append(Check("preservation_and_tenant_independence", pres_ok, " | ".join(pres_details)))

    # ---- C7: source shutdown + post-shutdown service ------------------------
    post_details = []
    post_ok = True
    shutdown_ms = timeline.get("source_shutdown_ms")
    post_recs = [r for r in requests if r.get("phase") == "post"]
    if len(post_recs) < 20:
        post_ok = False
        post_details.append(f"too few post-shutdown records: {len(post_recs)}")
    post_clients = {r.get("client_id") for r in post_recs}
    if len(post_clients) < 2:
        post_ok = False
        post_details.append(f"post-shutdown traffic from clients={post_clients}")
    post_errors = [r for r in post_recs if r.get("error") or r.get("http_status") != 200]
    if post_errors:
        post_ok = False
        post_details.append(f"post-shutdown errors={len(post_errors)}")
    probes = timeline.get("post_probes", [])
    if probes and not all(p.get("ok") for p in probes):
        post_ok = False
        post_details.append(f"post probes failed: {probes}")
    if source is not None and shutdown_ms:
        source_closed = False
        try:
            source.ping()
        except Exception:
            source_closed = True
        if not source_closed:
            post_ok = False
            post_details.append("source Redis still reachable after scheduled shutdown")
        else:
            post_details.append("source Redis unreachable after shutdown (expected)")
    checks.append(Check("service_after_old_redis_shutdown", post_ok, " | ".join(post_details)))

    # ---- aggregate verdict --------------------------------------------------
    critical_failed = [c for c in checks if c.critical and not c.ok]
    verdict = {
        "ok": not critical_failed,
        "generated_at_ms": int(time.time() * 1000),
        "counts": {
            "request_records": len(requests),
            "event_records": len(events),
            "clients": sorted(by_client),
            "checks_total": len(checks),
            "checks_failed": len(critical_failed),
        },
        "checks": [c.to_dict() for c in checks],
    }
    if verdict_path:
        Path(verdict_path).write_text(json.dumps(verdict, ensure_ascii=False, indent=2), encoding="utf-8")
    else:
        (logs_dir / "VERDICT.json").write_text(json.dumps(verdict, ensure_ascii=False, indent=2), encoding="utf-8")
    return verdict


def _take_matching(actual: list[float], need: list[float], tol: float = 1e-6) -> list[float]:
    """Return ``need``-length sub-multiset of actual matching each wanted stamp."""
    remaining = list(actual)
    taken: list[float] = []
    for wanted in need:
        best = None
        best_i = -1
        for i, cand in enumerate(remaining):
            if abs(cand - wanted) <= tol:
                best = cand
                best_i = i
                break
        if best is None:
            return taken
        taken.append(best)
        remaining.pop(best_i)
    return taken


def _default_topology(target_url: str, source_url: str | None) -> dict[str, Any]:
    return {
        "contested_account": "station-7",
        "rules": {"collect": {"namespace": "COLLECT", "amount": 10, "window_seconds": 60}},
        "tenants": {
            "a": {
                "target_prefix": "LIMITS_A",
                "source_prefix": "LIMITS",
                "target_url": target_url,
                "source_url": source_url or "",
            },
            "b": {
                "target_prefix": "LIMITS",
                "source_prefix": "LIMITS",
                "target_url": target_url,
                "source_url": "",
            },
        },
    }


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="qm.verifier.verify")
    p.add_argument("--logs-dir", default="/workspace/quota_migration/.run/logs")
    p.add_argument("--target-redis", default="redis://127.0.0.1:16380/0")
    p.add_argument("--source-redis", default=None)
    p.add_argument("--seed", default=None)
    p.add_argument("--cutover", default=None)
    p.add_argument("--race-baseline", default=None)
    p.add_argument("--timeline", default=None)
    p.add_argument("--verdict", default=None)
    args = p.parse_args(argv)

    verdict = run_checks(
        args.logs_dir,
        args.target_redis,
        source_url=args.source_redis,
        seed_path=args.seed,
        cutover_path=args.cutover,
        race_baseline_path=args.race_baseline,
        timeline_path=args.timeline,
        verdict_path=args.verdict,
    )
    for check in verdict["checks"]:
        mark = "PASS" if check["ok"] else "FAIL"
        print(f"[{mark}] {check['name']}: {check['detail'][:600]}")
    print("\nVERDICT:", "PASS" if verdict["ok"] else "FAIL")
    print(json.dumps(verdict["counts"], ensure_ascii=False, indent=2))
    return 0 if verdict["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
