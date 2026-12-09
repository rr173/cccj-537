"""Configuration for the tenant quota collection service.

The scenario rule is the canonical limits moving-window rule
"at most ``amount`` units in any rolling ``window_seconds``".

For the headline scenario that is exactly::

    RateLimitItemPerMinute(amount=10, namespace="COLLECT")

whose key for account ``station-7`` is::

    COLLECT/station-7/10/1/minute

and, with the library default ``key_prefix="LIMITS"``, the Redis key is::

    LIMITS:COLLECT/station-7/10/1/minute

The value is a Redis LIST of timestamp strings (newest first) -- the exact
``limits`` Redis moving-window layout produced by
``limits/resources/redis/lua_scripts/acquire_moving_window.lua``.
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class RuleSpec:
    """A quota rule: ``amount`` positive integer units per rolling window."""

    name: str
    namespace: str
    amount: int
    window_seconds: int

    def __post_init__(self) -> None:
        if not isinstance(self.amount, int) or self.amount <= 0:
            raise ValueError(f"rule {self.name!r}: amount must be a positive int")
        if not isinstance(self.window_seconds, int) or self.window_seconds <= 0:
            raise ValueError(
                f"rule {self.name!r}: window_seconds must be a positive int"
            )

    def item(self, account: str):
        """Build the matching ``limits.RateLimitItem`` for ``account``.

        Windows that are a whole number of minutes use
        ``RateLimitItemPerMinute`` (so the key suffix stays
        ``<amount>/<multiples>/minute`` exactly like the library); shorter
        windows use ``RateLimitItemPerSecond`` with multiples=window seconds.
        """
        from limits import RateLimitItemPerMinute, RateLimitItemPerSecond

        account = str(account)
        if self.window_seconds % 60 == 0:
            multiples = self.window_seconds // 60
            return RateLimitItemPerMinute(
                self.amount, multiples=multiples, namespace=self.namespace
            )
        return RateLimitItemPerSecond(
            self.amount, multiples=self.window_seconds, namespace=self.namespace
        )

    def key_suffix(self, account: str) -> str:
        return self.item(account).key_for(account)

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "namespace": self.namespace,
            "amount": self.amount,
            "window_seconds": self.window_seconds,
        }


DEFAULT_RULES: dict[str, RuleSpec] = {
    "collect": RuleSpec(
        name="collect", namespace="COLLECT", amount=10, window_seconds=60
    ),
}


def rules_from_env() -> dict[str, RuleSpec]:
    """Load rules from ``QM_RULES_JSON`` if present, else the default."""
    raw = os.environ.get("QM_RULES_JSON")
    if not raw:
        return dict(DEFAULT_RULES)
    data = json.loads(raw)
    rules: dict[str, RuleSpec] = {}
    for name, spec in data.items():
        rules[name] = RuleSpec(
            name=name,
            namespace=spec.get("namespace", "COLLECT"),
            amount=int(spec["amount"]),
            window_seconds=int(spec["window_seconds"]),
        )
    return rules


@dataclass
class AppConfig:
    tenant_id: str = "a"
    instance_id: str = "app-a1"
    redis_uri: str = "redis://127.0.0.1:16379/0"
    key_prefix: str = "LIMITS"
    listen_host: str = "0.0.0.0"
    port: int = 8080
    migration_token: str = "quota-migrate-token"
    config_file: str | None = None
    rules: dict[str, RuleSpec] = field(default_factory=lambda: dict(DEFAULT_RULES))

    @classmethod
    def from_env(cls) -> "AppConfig":
        cfg = cls(
            tenant_id=os.environ.get("TENANT_ID", "a"),
            instance_id=os.environ.get("INSTANCE_ID", "app-a1"),
            redis_uri=os.environ.get("REDIS_URI", "redis://127.0.0.1:16379/0"),
            key_prefix=os.environ.get("KEY_PREFIX", "LIMITS"),
            listen_host=os.environ.get("LISTEN_HOST", "0.0.0.0"),
            port=int(os.environ.get("PORT", "8080")),
            migration_token=os.environ.get(
                "MIGRATION_TOKEN", "quota-migrate-token"
            ),
            config_file=os.environ.get("CONFIG_FILE") or None,
            rules=rules_from_env(),
        )
        if cfg.config_file:
            cfg.apply_dict(cfg._read_file(cfg.config_file), source="file")
        return cfg

    @staticmethod
    def _read_file(path: str) -> dict[str, Any]:
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)

    def apply_dict(self, patch: dict[str, Any], source: str = "admin") -> list[str]:
        """Apply a partial configuration patch. Returns changed field names."""
        changed: list[str] = []
        mapping = {
            "tenant_id": "tenant_id",
            "instance_id": "instance_id",
            "redis_uri": "redis_uri",
            "key_prefix": "key_prefix",
            "port": "port",
            "migration_token": "migration_token",
        }
        for key, attr in mapping.items():
            if key in patch and patch[key] is not None:
                value = patch[key]
                if attr == "port":
                    value = int(value)
                if getattr(self, attr) != value:
                    setattr(self, attr, value)
                    changed.append(key)
        if "rules" in patch and patch["rules"]:
            rules: dict[str, RuleSpec] = {}
            for name, spec in patch["rules"].items():
                rules[name] = RuleSpec(
                    name=name,
                    namespace=spec.get("namespace", "COLLECT"),
                    amount=int(spec["amount"]),
                    window_seconds=int(spec["window_seconds"]),
                )
            self.rules = rules
            changed.append("rules")
        return changed

    def reload_file(self) -> list[str]:
        if not self.config_file:
            return []
        return self.apply_dict(self._read_file(self.config_file), source="file")

    def public(self) -> dict[str, Any]:
        return {
            "tenant_id": self.tenant_id,
            "instance_id": self.instance_id,
            "redis_uri": self.redis_uri,
            "redis_host": self._redis_host(),
            "key_prefix": self.key_prefix,
            "listen": f"{self.listen_host}:{self.port}",
            "rules": {name: r.to_dict() for name, r in self.rules.items()},
            "config_file": self.config_file,
        }

    def _redis_host(self) -> str:
        try:
            from urllib.parse import urlparse

            u = urlparse(self.redis_uri)
            return f"{u.hostname}:{u.port or 6379}/{u.path.lstrip('/') or 0}"
        except Exception:  # pragma: no cover - defensive
            return self.redis_uri
