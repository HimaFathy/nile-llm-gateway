"""Runtime configuration, read from the environment.

Nothing secret has a default: the upstream key is either forwarded from the
caller or supplied by the deployment. There is no key, host or account name in
this repository.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field


def _int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


def _float(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


@dataclass(frozen=True)
class Settings:
    upstream_url: str = field(default_factory=lambda: os.environ.get("GATEWAY_UPSTREAM_URL", ""))
    upstream_key: str = field(default_factory=lambda: os.environ.get("GATEWAY_UPSTREAM_KEY", ""))
    request_timeout_s: float = field(default_factory=lambda: _float("GATEWAY_TIMEOUT_S", 30.0))
    connect_timeout_s: float = field(default_factory=lambda: _float("GATEWAY_CONNECT_TIMEOUT_S", 5.0))
    max_attempts: int = field(default_factory=lambda: _int("GATEWAY_MAX_ATTEMPTS", 4))
    retry_budget_s: float = field(default_factory=lambda: _float("GATEWAY_RETRY_BUDGET_S", 12.0))
    backoff_base_s: float = field(default_factory=lambda: _float("GATEWAY_BACKOFF_BASE_S", 0.05))
    backoff_cap_s: float = field(default_factory=lambda: _float("GATEWAY_BACKOFF_CAP_S", 2.0))
    cache_ttl_s: float = field(default_factory=lambda: _float("GATEWAY_CACHE_TTL_S", 300.0))
    cache_max_entries: int = field(default_factory=lambda: _int("GATEWAY_CACHE_MAX_ENTRIES", 2048))
    rate_limit_per_min: int = field(default_factory=lambda: _int("GATEWAY_RATE_LIMIT_PER_MIN", 600))
    rate_limit_burst: int = field(default_factory=lambda: _int("GATEWAY_RATE_LIMIT_BURST", 60))
    breaker_fail_threshold: int = field(default_factory=lambda: _int("GATEWAY_BREAKER_FAILS", 20))
    breaker_reset_s: float = field(default_factory=lambda: _float("GATEWAY_BREAKER_RESET_S", 5.0))
    max_inflight: int = field(default_factory=lambda: _int("GATEWAY_MAX_INFLIGHT", 64))
    shared_db: str = field(default_factory=lambda: os.environ.get("GATEWAY_SHARED_DB", ""))
    drain_timeout_s: float = field(default_factory=lambda: _float("GATEWAY_DRAIN_TIMEOUT_S", 15.0))

    def validate(self) -> None:
        if not self.upstream_url:
            raise ValueError("GATEWAY_UPSTREAM_URL is required")
