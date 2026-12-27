"""Per-client token bucket.

The gateway's own limit protects the upstream from a single noisy caller. It is
separate from the upstream's 429s, which are retried rather than blamed on the
client.
"""
from __future__ import annotations

import threading
import time


class TokenBucket:
    def __init__(self, per_minute: int, burst: int):
        self.rate_per_s = per_minute / 60.0
        self.capacity = float(burst)
        self._tokens: dict[str, float] = {}
        self._last: dict[str, float] = {}
        self._lock = threading.Lock()

    def allow(self, client: str) -> tuple[bool, float]:
        """Return (allowed, retry_after_s)."""
        now = time.monotonic()
        with self._lock:
            tokens = self._tokens.get(client, self.capacity)
            last = self._last.get(client, now)
            tokens = min(self.capacity, tokens + (now - last) * self.rate_per_s)
            self._last[client] = now
            if tokens >= 1.0:
                self._tokens[client] = tokens - 1.0
                return True, 0.0
            self._tokens[client] = tokens
            needed = (1.0 - tokens) / self.rate_per_s if self.rate_per_s else 60.0
            return False, needed
