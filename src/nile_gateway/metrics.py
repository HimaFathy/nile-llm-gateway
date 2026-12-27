"""Counters and latency percentiles, in-process and dependency free."""
from __future__ import annotations

import threading
import time
from collections import deque


class Metrics:
    def __init__(self, window: int = 20000):
        self._lock = threading.Lock()
        self._latencies: deque[float] = deque(maxlen=window)
        self._ttfb: deque[float] = deque(maxlen=window)
        self._counts: dict[str, int] = {}
        self._started = time.time()
        self.inflight = 0
        self.peak_inflight = 0

    def incr(self, name: str, amount: int = 1) -> None:
        with self._lock:
            self._counts[name] = self._counts.get(name, 0) + amount

    def observe(self, seconds: float) -> None:
        with self._lock:
            self._latencies.append(seconds)

    def observe_stream_ttfb(self, seconds: float) -> None:
        with self._lock:
            self._ttfb.append(seconds)

    def enter(self) -> None:
        with self._lock:
            self.inflight += 1
            self.peak_inflight = max(self.peak_inflight, self.inflight)

    def leave(self) -> None:
        with self._lock:
            self.inflight -= 1

    def snapshot(self) -> dict:
        with self._lock:
            data = sorted(self._latencies)
            counts = dict(self._counts)
            inflight, peak = self.inflight, self.peak_inflight
        return {
            "uptime_s": round(time.time() - self._started, 1),
            "requests": counts,
            "inflight": inflight,
            "peak_inflight": peak,
            "latency_ms": _percentiles(data),
            "stream_ttfb_ms": _percentiles(sorted(self._ttfb)),
        }


def _percentiles(sorted_ms: list[float]) -> dict:
    if not sorted_ms:
        return {"count": 0}
    def pick(q: float) -> float:
        idx = min(len(sorted_ms) - 1, max(0, int(round(q * (len(sorted_ms) - 1)))))
        return round(sorted_ms[idx], 2)
    return {
        "count": len(sorted_ms),
        "p50": pick(0.50),
        "p95": pick(0.95),
        "p99": pick(0.99),
        "max": round(sorted_ms[-1], 2),
        "mean": round(sum(sorted_ms) / len(sorted_ms), 2),
    }
