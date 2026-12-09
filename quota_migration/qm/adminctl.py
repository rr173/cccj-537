"""Small admin helper for the quota app (used inside containers / scripts).

Examples (both --url placements are accepted):
    python -m qm.adminctl health --url http://127.0.0.1:8080
    python -m qm.adminctl --url http://app-a1:8080 config \
        --redis-uri redis://redis-b:6379/0 --key-prefix LIMITS_A
    python -m qm.adminctl config --url http://app-a1:8080 \
        --redis-uri redis://redis-b:6379/0 --key-prefix LIMITS_A
    python -m qm.adminctl barrier --url http://app-a1:8080
    python -m qm.adminctl resume  --url http://app-a1:8080
"""

from __future__ import annotations

import argparse
import json
import sys

from qm.httpjson import HttpError, http_json

DEFAULT_TOKEN = "quota-migrate-token"


def _add_url(p: argparse.ArgumentParser) -> None:
    # SUPPRESS default so a subcommand-level --url does not clobber a
    # main-parser --url provided before the subcommand. Presence is checked
    # after parsing so either argument order works.
    p.add_argument("--url", default=argparse.SUPPRESS, help="app base URL")


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="qm.adminctl")
    p.add_argument("--url", default=None, help="app base URL (may also follow the subcommand)")
    p.add_argument("--token", default=DEFAULT_TOKEN)
    sub = p.add_subparsers(dest="cmd", required=True)

    for name in ("health", "state"):
        sp = sub.add_parser(name)
        _add_url(sp)

    pc = sub.add_parser("config")
    _add_url(pc)
    pc.add_argument("--redis-uri")
    pc.add_argument("--key-prefix")
    pc.add_argument("--tenant-id")
    pc.add_argument("--instance-id")

    pb = sub.add_parser("barrier")
    _add_url(pb)
    pb.add_argument("--epoch", type=int, default=1)
    pb.add_argument("--timeout", type=float, default=15)

    pr = sub.add_parser("resume")
    _add_url(pr)
    pr.add_argument("--epoch", type=int, default=1)
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    url = args.url
    if not url:
        print("error: --url is required", file=sys.stderr)
        return 2
    base = url.rstrip("/")
    token = args.token
    try:
        if args.cmd == "health":
            out = http_json("GET", f"{base}/healthz", timeout=5)
        elif args.cmd == "state":
            out = http_json("GET", f"{base}/admin/state", timeout=5, token=token)
        elif args.cmd == "config":
            patch = {
                k: v
                for k, v in (
                    ("redis_uri", args.redis_uri),
                    ("key_prefix", args.key_prefix),
                    ("tenant_id", args.tenant_id),
                    ("instance_id", args.instance_id),
                )
                if v is not None
            }
            patch["token"] = token
            out = http_json("POST", f"{base}/admin/config", patch, timeout=10, token=token)
        elif args.cmd == "barrier":
            out = http_json(
                "POST",
                f"{base}/admin/migration/barrier",
                {"token": token, "epoch": args.epoch, "timeout": args.timeout},
                timeout=args.timeout + 10,
                token=token,
            )
        elif args.cmd == "resume":
            out = http_json(
                "POST",
                f"{base}/admin/migration/resume",
                {"token": token, "epoch": args.epoch},
                timeout=10,
                token=token,
            )
        else:  # pragma: no cover
            print(f"unknown cmd {args.cmd}", file=sys.stderr)
            return 2
    except HttpError as exc:
        print(json.dumps({"ok": False, "error": str(exc)}, ensure_ascii=False))
        return 1
    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0 if out.get("ok", True) else 1


if __name__ == "__main__":
    raise SystemExit(main())
