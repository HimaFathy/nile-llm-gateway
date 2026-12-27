"""A small TTL + LRU cache for identical completions.

Only deterministic requests are cacheable: a non-zero temperature means the
provider is allowed to answer differently each time, so caching it would change
behaviour, not save work.
"""
from __future__ import annotations

import hashlib
import json
import threading
import time
from collections import OrderedDict
from dataclasses import dataclass

CACHEABLE_KEYS = ("model", "messages", "max_tokens", "stop", "response_format", "seed", "tools")


def cache_key(body: dict) -> str | None:
    """Return a stable key for a deterministic request, else None."""
    if float(body.get("temperature", 0) or 0) > 0:
        return None
    payload = {k: body.get(k) for k in CACHEABLE_KEYS if k in body}
    blob = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


@dataclass
class Entry:
    value: dict
    expires_at: float


class TTLCache:
    def __init__(self, ttl_s: float, max_entries: int):
        self.ttl_s = ttl_s
        self.max_entries = max_entries
        self._data: OrderedDict[str, Entry] = OrderedDict()
        self._lock = threading.Lock()
        self.hits = 0
        self.misses = 0
        self.stores = 0
        self.evictions = 0

    def get(self, key: str | None) -> dict | None:
        if key is None:
            return None
        now = time.monotonic()
        with self._lock:
            entry = self._data.get(key)
            if entry is None:
                self.misses += 1
                return None
            if entry.expires_at <= now:
                self._data.pop(key, None)
                self.misses += 1
                return None
            self._data.move_to_end(key)
            self.hits += 1
            return entry.value

    def set(self, key: str | None, value: dict) -> None:
        if key is None:
            return
        with self._lock:
            self._data[key] = Entry(value, time.monotonic() + self.ttl_s)
            self._data.move_to_end(key)
            self.stores += 1
            while len(self._data) > self.max_entries:
                self._data.popitem(last=False)
                self.evictions += 1

    def stats(self) -> dict:
        with self._lock:
            total = self.hits + self.misses
            return {
                "entries": len(self._data),
                "hits": self.hits,
                "misses": self.misses,
                "stores": self.stores,
                "evictions": self.evictions,
                "hit_rate": round(self.hits / total, 4) if total else 0.0,
            }
