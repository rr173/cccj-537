"""Tiny JSON HTTP helper (stdlib only) used by orchestration and admin tools."""

from __future__ import annotations

import json
import urllib.error
import urllib.request
from typing import Any


class HttpError(RuntimeError):
    def __init__(self, url: str, status: int | None, body: str, error: str | None = None):
        super().__init__(
            f"HTTP call failed: {url} status={status} error={error} body={body[:300]}"
        )
        self.url = url
        self.status = status
        self.body = body
        self.error = error


def http_json(
    method: str,
    url: str,
    payload: dict[str, Any] | None = None,
    *,
    timeout: float = 15.0,
    token: str | None = None,
) -> dict[str, Any]:
    data = None
    headers = {"Accept": "application/json"}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    if token:
        headers["X-Migration-Token"] = token
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            status = resp.status
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        raise HttpError(url, exc.code, body) from exc
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise HttpError(url, None, "", error=repr(exc)) from exc
    try:
        return json.loads(raw) if raw else {}
    except json.JSONDecodeError as exc:
        raise HttpError(url, status, raw, error=f"bad json: {exc}") from exc


def wait_healthz(urls: list[str], *, timeout: float = 60.0, interval: float = 0.5) -> None:
    import time

    deadline = time.time() + timeout
    last: dict[str, str] = {}
    while time.time() < deadline:
        pending = []
        for url in urls:
            try:
                state = http_json("GET", f"{url.rstrip('/')}/healthz", timeout=3)
                if not state.get("ok"):
                    last[url] = f"not ok: {state}"
                    pending.append(url)
                else:
                    last[url] = "ok"
            except HttpError as exc:
                last[url] = str(exc)
                pending.append(url)
        if not pending:
            return
        time.sleep(interval)
    raise RuntimeError(f"apps did not become healthy within {timeout}s: {last}")
