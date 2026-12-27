"""Shared cache and circuit breaker across gateway processes.

One process is a single point of failure and a single cache: run two replicas and
each has its own hit rate, its own breaker, and its own idea of whether the
provider is healthy. This module puts both in a SQLite file, which is enough for
a handful of processes on one host and honest about what it is not: a
multi-host deployment needs Redis or similar, and the interface here is the same
shape so swapping it is a small change.
"""
from __future__ import annotations

import json
import sqlite3
import threading
import time
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS cache (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    expires_at REAL NOT NULL,
    used_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS counters (
    name TEXT PRIMARY KEY,
    value INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS breaker (
    name TEXT PRIMARY KEY,
    failures INTEGER NOT NULL DEFAULT 0,
    opened_at REAL
);
"""


class SharedStore:
    def __init__(self, path: str, ttl_s: float, max_entries: int,
                 fail_threshold: int, reset_s: float):
        self.path = path
        self.ttl_s = ttl_s
        self.max_entries = max_entries
        self.fail_threshold = fail_threshold
        self.reset_s = reset_s
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        with self._connect() as conn:
            conn.executescript(SCHEMA)
            conn.execute("PRAGMA journal_mode=WAL")

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.path, timeout=5.0)
        conn.execute("PRAGMA busy_timeout=5000")
        return conn

    def _bump(self, conn, name: str, amount: int = 1) -> None:
        conn.execute(
            "INSERT INTO counters(name, value) VALUES(?, ?) "
            "ON CONFLICT(name) DO UPDATE SET value = value + ?",
            (name, amount, amount))

    # -------------------------------------------------------------------- cache
    def cache_get(self, key: str | None) -> dict | None:
        if key is None:
            return None
        now = time.time()
        with self._lock, self._connect() as conn:
            row = conn.execute("SELECT value, expires_at FROM cache WHERE key = ?",
                               (key,)).fetchone()
            if row is None or row[1] <= now:
                if row is not None:
                    conn.execute("DELETE FROM cache WHERE key = ?", (key,))
                self._bump(conn, "misses")
                return None
            conn.execute("UPDATE cache SET used_at = ? WHERE key = ?", (now, key))
            self._bump(conn, "hits")
            return json.loads(row[0])

    def cache_set(self, key: str | None, value: dict) -> None:
        if key is None:
            return
        now = time.time()
        with self._lock, self._connect() as conn:
            conn.execute(
                "INSERT INTO cache(key, value, expires_at, used_at) VALUES(?,?,?,?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value, "
                "expires_at=excluded.expires_at, used_at=excluded.used_at",
                (key, json.dumps(value), now + self.ttl_s, now))
            self._bump(conn, "stores")
            total = conn.execute("SELECT COUNT(*) FROM cache").fetchone()[0]
            if total > self.max_entries:
                # Evict the least recently used entries beyond the cap.
                conn.execute(
                    "DELETE FROM cache WHERE key IN ("
                    "  SELECT key FROM cache ORDER BY used_at ASC LIMIT ?)",
                    (total - self.max_entries,))
                self._bump(conn, "evictions", total - self.max_entries)

    def cache_stats(self) -> dict:
        with self._lock, self._connect() as conn:
            rows = dict(conn.execute("SELECT name, value FROM counters").fetchall())
            entries = conn.execute("SELECT COUNT(*) FROM cache").fetchone()[0]
        hits, misses = rows.get("hits", 0), rows.get("misses", 0)
        total = hits + misses
        return {"entries": entries, "hits": hits, "misses": misses,
                "stores": rows.get("stores", 0), "evictions": rows.get("evictions", 0),
                "hit_rate": round(hits / total, 4) if total else 0.0,
                "shared": True}

    # ------------------------------------------------------------------ breaker
    def breaker_allow(self, name: str = "upstream") -> bool:
        with self._lock, self._connect() as conn:
            row = conn.execute("SELECT opened_at FROM breaker WHERE name = ?",
                               (name,)).fetchone()
        if row is None or row[0] is None:
            return True
        return time.time() - row[0] >= self.reset_s

    def breaker_state(self, name: str = "upstream") -> str:
        with self._lock, self._connect() as conn:
            row = conn.execute("SELECT opened_at FROM breaker WHERE name = ?",
                               (name,)).fetchone()
        if row is None or row[0] is None:
            return "closed"
        return "half_open" if time.time() - row[0] >= self.reset_s else "open"

    def breaker_success(self, name: str = "upstream") -> None:
        with self._lock, self._connect() as conn:
            conn.execute(
                "INSERT INTO breaker(name, failures, opened_at) VALUES(?,0,NULL) "
                "ON CONFLICT(name) DO UPDATE SET failures = 0, opened_at = NULL", (name,))

    def breaker_failure(self, name: str = "upstream") -> None:
        with self._lock, self._connect() as conn:
            row = conn.execute("SELECT failures, opened_at FROM breaker WHERE name = ?",
                               (name,)).fetchone()
            failures = (row[0] if row else 0) + 1
            opened_at = row[1] if row else None
            if opened_at is None and failures >= self.fail_threshold:
                opened_at = time.time()
                self._bump(conn, "breaker_opened")
            conn.execute(
                "INSERT INTO breaker(name, failures, opened_at) VALUES(?,?,?) "
                "ON CONFLICT(name) DO UPDATE SET failures = excluded.failures, "
                "opened_at = excluded.opened_at", (name, failures, opened_at))

    def breaker_opened_total(self) -> int:
        with self._lock, self._connect() as conn:
            row = conn.execute("SELECT value FROM counters WHERE name = 'breaker_opened'").fetchone()
        return row[0] if row else 0
