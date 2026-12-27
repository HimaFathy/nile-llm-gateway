"""Circuit breaker: stop hammering an upstream that is already failing.

Closed -> (fail_threshold consecutive failures) -> Open -> (reset_s) -> Half-open
Half-open lets one probe through; success closes, failure re-opens.
"""
from __future__ import annotations

import threading
import time


class CircuitBreaker:
    def __init__(self, fail_threshold: int, reset_s: float):
        self.fail_threshold = fail_threshold
        self.reset_s = reset_s
        self._failures = 0
        self._opened_at: float | None = None
        self._probing = False
        self._lock = threading.Lock()
        self.opened_total = 0

    @property
    def state(self) -> str:
        with self._lock:
            if self._opened_at is None:
                return "closed"
            if time.monotonic() - self._opened_at >= self.reset_s:
                return "half_open"
            return "open"

    def allow(self) -> bool:
        with self._lock:
            if self._opened_at is None:
                return True
            if time.monotonic() - self._opened_at >= self.reset_s:
                if self._probing:
                    return False
                self._probing = True
                return True
            return False

    def record_success(self) -> None:
        with self._lock:
            self._failures = 0
            self._opened_at = None
            self._probing = False

    def record_failure(self) -> None:
        with self._lock:
            self._probing = False
            self._failures += 1
            if self._opened_at is None and self._failures >= self.fail_threshold:
                self._opened_at = time.monotonic()
                self.opened_total += 1
