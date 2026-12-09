"""Command line entry point for online tenant quota migration.

Examples
--------
One migration naming the tenant and the two Redis sets (the headline
requirement)::

    python -m qm.migration.cli migrate \\
        --tenant a \\
        --source redis://redis-a:6379/0 \\
        --target redis://redis-b:6379/0 \\
        --source-prefix LIMITS --target-prefix LIMITS_A \\
        --app-urls http://app-a1:8080,http://app-a2:8080 \\
        --wait-reloaded-prefix LIMITS_A

Running only the continuous sync sidecar (reconciles until stopped)::

    python -m qm.migration.cli sync --tenant a \\
        --source redis://redis-a:6379/0 --target redis://redis-b:6379/0 \\
        --source-prefix LIMITS --target-prefix LIMITS_A

Performing the barrier cutover against an already-running sync::

    python -m qm.migration.cli cutover --tenant a \\
        --source redis://redis-a:6379/0 --target redis://redis-b:6379/0 \\
        --source-prefix LIMITS --target-prefix LIMITS_A \\
        --app-urls http://app-a1:8080,http://app-a2:8080

Inspecting / verifying::

    python -m qm.migration.cli status --tenant a \\
        --source ... --target ...
    python -m qm.migration.cli verify --tenant a \\
        --source ... --target ...
"""

from __future__ import annotations

import argparse
import json
import signal
import sys
import time

from qm.httpjson import wait_healthz
from . import model, protocol
from .runner import MigrationOrchestrator, MigrationSpec, SyncRunner


def _add_common(p: argparse.ArgumentParser) -> None:
    p.add_argument("--tenant", required=True, help="tenant id being moved, e.g. a")
    p.add_argument("--source", required=True, help="source Redis URI (old tenant DB)")
    p.add_argument("--target", required=True, help="target Redis URI (destination DB)")
    p.add_argument("--source-prefix", default="LIMITS", help="limits key_prefix on source")
    p.add_argument(
        "--target-prefix",
        default=None,
        help="tenant-scoped limits key_prefix on target (default: LIMITS_TENANT_<TENANT>)",
    )
    p.add_argument("--epoch", type=int, default=1)
    p.add_argument("--token", default="quota-migrate-token", help="admin API token")
    p.add_argument("--sync-interval", type=float, default=0.1)


def _spec(args: argparse.Namespace) -> MigrationSpec:
    target_prefix = args.target_prefix or f"LIMITS_TENANT_{str(args.tenant).upper()}"
    return MigrationSpec(
        tenant=args.tenant,
        source_uri=args.source,
        target_uri=args.target,
        source_prefix=args.source_prefix,
        target_prefix=target_prefix,
        epoch=args.epoch,
        token=args.token,
        sync_interval=args.sync_interval,
    )


def _split_urls(raw: str | None) -> list[str]:
    if not raw:
        return []
    return [u.strip().rstrip("/") for u in raw.split(",") if u.strip()]


def cmd_sync(args: argparse.Namespace) -> int:
    spec = _spec(args)
    runner = SyncRunner(spec)
    runner.start()
    print(
        f"[sync] tenant={spec.tenant} {spec.source_prefix}@{spec.source_uri} -> "
        f"{spec.target_prefix}@{spec.target_uri} every {spec.sync_interval}s",
        flush=True,
    )
    stop = {"flag": False}

    def _handle(signum, frame):  # noqa: ANN001
        stop["flag"] = True

    signal.signal(signal.SIGTERM, _handle)
    signal.signal(signal.SIGINT, _handle)
    while not stop["flag"]:
        time.sleep(0.2)
    runner.stop()
    print(f"[sync] stopped after {runner.ticks} ticks; errors={len(runner.errors)}", flush=True)
    return 0 if not runner.errors else 2


def cmd_cutover(args: argparse.Namespace) -> int:
    spec = _spec(args)
    app_urls = _split_urls(args.app_urls)
    if not app_urls:
        print("error: cutover requires --app-urls (migration-aware app instances)", file=sys.stderr)
        return 2
    orch = MigrationOrchestrator(spec)
    report = orch.cutover(app_urls)
    print(json.dumps(report.to_dict(), ensure_ascii=False, indent=2))
    if not report.final_equal or len(report.resume_acks) != len(app_urls):
        print("[cutover] FAILED", file=sys.stderr)
        return 1
    print(f"[cutover] OK: {len(app_urls)} apps resumed on {spec.target_prefix}@{spec.target_uri}")
    return 0


def cmd_migrate(args: argparse.Namespace) -> int:
    spec = _spec(args)
    app_urls = _split_urls(args.app_urls)
    orch = MigrationOrchestrator(spec)
    runner = orch.start_sync()
    print(f"[migrate] sync started; {runner.ticks} tick loop running", flush=True)

    if app_urls:
        wait_healthz(app_urls, timeout=args.health_timeout)
        if args.wait_reloaded_prefix:
            print(
                f"[migrate] waiting for all apps to reload prefix={args.wait_reloaded_prefix}",
                flush=True,
            )
            states = orch.wait_for_apps_reloaded(
                app_urls,
                target_prefix=args.wait_reloaded_prefix,
                target_host=args.wait_reloaded_host or None,
                timeout=args.reload_timeout,
            )
            for st in states:
                cfg = st.get("config", {})
                au = st.get("authority", {})
                print(
                    f"[migrate]   {st.get('url')} instance={cfg.get('instance_id')} "
                    f"prefix={cfg.get('key_prefix')} redis={cfg.get('redis_host')} "
                    f"authority={au.get('phase')}/{au.get('prefix')}",
                    flush=True,
                )
        elif args.sync_seconds:
            print(f"[migrate] syncing for {args.sync_seconds}s before cutover", flush=True)
            time.sleep(args.sync_seconds)
    else:
        print(
            "[migrate] no --app-urls: running sync only; use `cutover` with app URLs "
            "for the barrier switch",
            flush=True,
        )
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            runner.stop()
            return 0

    print("[migrate] converging before barrier ...", flush=True)
    runner.wait_converged(timeout=args.converge_timeout)
    report = orch.cutover(app_urls) if app_urls else None
    if report is not None:
        out = report.to_dict()
        print(json.dumps(out, ensure_ascii=False, indent=2))
        if not report.final_equal:
            return 1
    print(
        f"[migrate] DONE tenant={spec.tenant} is now served from "
        f"{spec.target_prefix}@{spec.target_uri}; source {spec.source_uri} can be shut down"
    )
    return 0


def cmd_status(args: argparse.Namespace) -> int:
    source = model.make_client(args.source)
    target = model.make_client(args.target)
    ms = protocol.read_manifest(source, args.tenant)
    mt = protocol.read_manifest(target, args.tenant)
    print("manifest on source:", json.dumps(ms.to_dict() if ms else None, ensure_ascii=False))
    print("manifest on target:", json.dumps(mt.to_dict() if mt else None, ensure_ascii=False))
    print("sync runner alive (source):", protocol.sync_runner_alive(source, args.tenant))
    for label, client, prefix in (
        ("source", source, args.source_prefix),
        ("target", target, args.target_prefix),
    ):
        keys = model.iter_data_keys(client, prefix)
        total = 0
        for k in keys:
            if client.type(k) == "list":
                total += client.llen(k)
        print(f"{label}: prefix={prefix} keys={len(keys)} total_list_entries={total}")
    return 0


def cmd_verify(args: argparse.Namespace) -> int:
    source = model.make_client(args.source)
    target = model.make_client(args.target)
    ok, report = model.lists_equal(
        source, target, args.source_prefix, args.target_prefix
    )
    print(json.dumps({"equal": ok, "keys": report}, ensure_ascii=False, indent=2))
    return 0 if ok else 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="qm.migration.cli", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    p_sync = sub.add_parser("sync", help="continuous reconcile loop + manifest")
    _add_common(p_sync)
    p_sync.set_defaults(func=cmd_sync)

    p_cut = sub.add_parser("cutover", help="barrier cutover to target")
    _add_common(p_cut)
    p_cut.add_argument("--app-urls", required=True, help="comma-separated app base URLs")
    p_cut.set_defaults(func=cmd_cutover)

    p_mig = sub.add_parser("migrate", help="sync + wait for reloads + cutover (one command)")
    _add_common(p_mig)
    p_mig.add_argument("--app-urls", default="", help="comma-separated app base URLs")
    p_mig.add_argument(
        "--wait-reloaded-prefix",
        default="",
        help="wait until apps report this configured prefix before cutover",
    )
    p_mig.add_argument("--wait-reloaded-host", default="", help="optional expected redis host:port/db")
    p_mig.add_argument("--health-timeout", type=float, default=60)
    p_mig.add_argument("--reload-timeout", type=float, default=120)
    p_mig.add_argument("--sync-seconds", type=float, default=0)
    p_mig.add_argument("--converge-timeout", type=float, default=15)
    p_mig.set_defaults(func=cmd_migrate)

    p_status = sub.add_parser("status", help="show manifests and key counts")
    _add_common(p_status)
    p_status.set_defaults(func=cmd_status)

    p_verify = sub.add_parser("verify", help="exact source/target list comparison")
    _add_common(p_verify)
    p_verify.set_defaults(func=cmd_verify)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
