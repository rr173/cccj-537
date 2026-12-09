"""Collection quota HTTP API backed by limits' Redis moving window.

Endpoints
---------
GET  /healthz                         liveness (always 200 once process is up)
GET  /readyz                          readiness (active authority Redis ping)
POST /v1/quota/deduct                 {"account","rule","units"} -> allow/reject
GET  /v1/quota/remaining?account=&rule=
POST /admin/config                    apply runtime config patch (reload)
POST /admin/reload                    re-read CONFIG_FILE
POST /admin/migration/barrier         global cutover drain barrier
POST /admin/migration/resume          release after cutover
GET  /admin/state                     router/config state

All quota responses are normal business results: an allowed deduction, a
quota rejection (``allowed=false``), or a remaining-window query.  Transport
or dependency failures are caught and returned as structured 5xx so clients
can record them; the end-to-end scenario asserts there are zero such records.
"""

from __future__ import annotations

import json
import logging
import os
import signal
import threading
import traceback
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from qm.config import AppConfig
from qm.limits_backend import UnknownRule
from qm.router import BarrierTimeout, MigrationRouter

LOG = logging.getLogger("quota-app")


def build_handler(router: MigrationRouter, token: str):
    class Handler(BaseHTTPRequestHandler):
        server_version = "QuotaApp/1.0"
        protocol_version = "HTTP/1.1"

        # Quieter default access log; we emit structured lines ourselves.
        def log_message(self, fmt: str, *args) -> None:  # noqa: A003
            LOG.debug("%s - %s", self.address_string(), fmt % args)

        # -- helpers ----------------------------------------------------------
        def _send_json(self, status: int, payload: dict) -> None:
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("X-Quota-Instance", router.config.instance_id)
            self.end_headers()
            try:
                self.wfile.write(body)
            except BrokenPipeError:
                pass

        def _read_json(self) -> dict:
            length = int(self.headers.get("Content-Length", 0) or 0)
            if length <= 0:
                return {}
            raw = self.rfile.read(length)
            try:
                data = json.loads(raw.decode("utf-8"))
            except json.JSONDecodeError as exc:
                raise BadRequest(f"invalid JSON body: {exc}") from exc
            if not isinstance(data, dict):
                raise BadRequest("JSON body must be an object")
            return data

        def _check_token(self, data: dict | None = None) -> bool:
            provided = self.headers.get("X-Migration-Token")
            if not provided and isinstance(data, dict):
                provided = data.get("token")
            return provided == token

        def _base_fields(self, op: str, account: str, rule: str) -> dict:
            return {
                "ok": True,
                "tenant": router.config.tenant_id,
                "instance_id": router.config.instance_id,
                "op": op,
                "rule": rule,
                "account": account,
                "authority": router.authority_descriptor(),
            }

        # -- routing ----------------------------------------------------------
        def do_GET(self) -> None:  # noqa: N802
            try:
                parsed = urlparse(self.path)
                path = parsed.path.rstrip("/") or "/"
                if path == "/healthz":
                    self._send_json(
                        200,
                        {
                            "ok": True,
                            "status": "healthy",
                            **router.state(),
                        },
                    )
                    return
                if path == "/readyz":
                    backend = router.resolve()
                    healthy = backend.ping()
                    self._send_json(200 if healthy else 503, {"ok": healthy, **router.state()})
                    return
                if path == "/admin/state":
                    if not self._check_token():
                        self._send_json(401, {"ok": False, "error": "bad token"})
                        return
                    self._send_json(200, router.state())
                    return
                if path == "/v1/quota/remaining":
                    q = parse_qs(parsed.query)
                    account = q.get("account", [""])[0]
                    rule = q.get("rule", ["collect"])[0]
                    self._handle_remaining(account, rule)
                    return
                self._send_json(404, {"ok": False, "error": f"unknown path {path!r}"})
            except BadRequest as exc:
                self._send_json(400, {"ok": False, "error": str(exc)})
            except Exception as exc:  # pragma: no cover - defensive boundary
                LOG.error("GET %s failed: %s\n%s", self.path, exc, traceback.format_exc())
                self._send_json(500, {"ok": False, "error": f"{type(exc).__name__}: {exc}"})

        def do_POST(self) -> None:  # noqa: N802
            try:
                parsed = urlparse(self.path)
                path = parsed.path.rstrip("/") or "/"
                data = self._read_json()

                if path == "/v1/quota/deduct":
                    self._handle_deduct(data)
                    return
                if path == "/admin/config":
                    if not self._check_token(data):
                        self._send_json(401, {"ok": False, "error": "bad token"})
                        return
                    patch = {
                        k: data[k]
                        for k in (
                            "redis_uri",
                            "key_prefix",
                            "tenant_id",
                            "instance_id",
                            "port",
                            "migration_token",
                            "rules",
                        )
                        if k in data
                    }
                    changed = router.apply_config_patch(patch)
                    self._send_json(200, {"ok": True, "changed": changed, **router.state()})
                    return
                if path == "/admin/reload":
                    if not self._check_token(data):
                        self._send_json(401, {"ok": False, "error": "bad token"})
                        return
                    changed = router.reload_config_file()
                    self._send_json(200, {"ok": True, "changed": changed, **router.state()})
                    return
                if path == "/admin/migration/barrier":
                    if not self._check_token(data):
                        self._send_json(401, {"ok": False, "error": "bad token"})
                        return
                    drain_timeout = float(data.get("timeout", 15))
                    result = router.enter_barrier(drain_timeout=drain_timeout)
                    status = 200 if result["barriered"] else 409
                    self._send_json(status, {"ok": result["barriered"], "epoch": data.get("epoch"), **result})
                    return
                if path == "/admin/migration/resume":
                    if not self._check_token(data):
                        self._send_json(401, {"ok": False, "error": "bad token"})
                        return
                    result = router.exit_barrier()
                    self._send_json(200, {"ok": True, "epoch": data.get("epoch"), **result})
                    return
                self._send_json(404, {"ok": False, "error": f"unknown path {path!r}"})
            except BadRequest as exc:
                self._send_json(400, {"ok": False, "error": str(exc)})
            except BarrierTimeout as exc:
                self._send_json(503, {"ok": False, "error": f"barrier timeout: {exc}"})
            except UnknownRule as exc:
                self._send_json(400, {"ok": False, "error": str(exc)})
            except Exception as exc:  # defensive boundary
                LOG.error("POST %s failed: %s\n%s", self.path, exc, traceback.format_exc())
                self._send_json(500, {"ok": False, "error": f"{type(exc).__name__}: {exc}"})

        # -- quota handlers ---------------------------------------------------
        def _validate_account(self, account: str) -> str:
            account = (account or "").strip()
            if not account or len(account) > 128:
                raise BadRequest("account must be a non-empty string (<=128 chars)")
            for ch in account:
                if ch in "/\x00" or ord(ch) < 32:
                    raise BadRequest("account contains invalid characters")
            return account

        def _handle_deduct(self, data: dict) -> None:
            account = self._validate_account(str(data.get("account", "")))
            rule = str(data.get("rule", "collect"))
            units = data.get("units", 1)
            if isinstance(units, bool) or not isinstance(units, int):
                raise BadRequest("units must be a positive integer")
            if units <= 0:
                # Rejected by validation; this is a client error, never a
                # quota deduction and never counted as a transport failure by
                # well-behaved clients (load generator only sends positive).
                raise BadRequest("units must be a positive integer")
            if units > 100_000:
                raise BadRequest("units too large")
            with router.operation() as backend:
                outcome = backend.deduct(rule, account, units)
            payload = self._base_fields("deduct", account, rule)
            payload["units"] = units
            payload.update(outcome.to_response())
            self._send_json(200, payload)

        def _handle_remaining(self, account: str, rule: str) -> None:
            account = self._validate_account(account)
            with router.operation() as backend:
                outcome = backend.remaining(rule, account)
            payload = self._base_fields("query", account, rule)
            payload["units"] = None
            payload.update(outcome.to_response())
            self._send_json(200, payload)

    return Handler


class BadRequest(ValueError):
    pass


def serve(config: AppConfig | None = None) -> None:
    logging.basicConfig(
        level=os.environ.get("QM_LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    config = config or AppConfig.from_env()
    router = MigrationRouter(config)
    handler = build_handler(router, config.migration_token)
    httpd = ThreadingHTTPServer((config.listen_host, config.port), handler)
    httpd.daemon_threads = True

    def _handle_sighup(signum, frame):  # noqa: ANN001
        try:
            changed = router.reload_config_file()
            LOG.info("SIGHUP config reload changed=%s", changed)
        except Exception:
            LOG.exception("SIGHUP config reload failed")

    try:
        signal.signal(signal.SIGHUP, _handle_sighup)
    except (ValueError, AttributeError):
        # SIGHUP only exists / can only be set in the main thread on Unix.
        pass

    LOG.info(
        "quota app listening on %s:%s tenant=%s instance=%s redis=%s prefix=%s rules=%s",
        config.listen_host,
        config.port,
        config.tenant_id,
        config.instance_id,
        config.redis_uri,
        config.key_prefix,
        sorted(config.rules),
    )
    try:
        httpd.serve_forever(poll_interval=0.2)
    except KeyboardInterrupt:
        pass
    finally:
        router.stop()
        httpd.server_close()


if __name__ == "__main__":
    serve()
