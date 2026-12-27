"""Concurrency sweep, plus a cache phase: throughput, latency and hit rate."""
from __future__ import annotations

import asyncio
import json
import sys
import time
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _harness import machine_info, stack  # noqa: E402

NO_LIMIT = {"GATEWAY_RATE_LIMIT_PER_MIN": "100000", "GATEWAY_RATE_LIMIT_BURST": "100000"}

LEVELS = [int(x) for x in __import__("os").environ.get("LOAD_LEVELS", "1,4,16,32").split(",")]
PER_LEVEL = int(__import__("os").environ.get("LOAD_PER_LEVEL", "100"))


def body(i: int, repeat_every: int | None = None, offset: int = 0) -> dict:
    tag = i if repeat_every is None else i % repeat_every
    return {"model": "fake-small",
            "messages": [{"role": "user", "content": f"load {offset}-{tag}"}],
            "max_tokens": 16}


async def level(url: str, concurrency: int, n: int, repeat_every: int | None,
                offset: int = 0) -> dict:
    gate = asyncio.Semaphore(concurrency)
    latencies: list[float] = []
    errors = 0

    async with httpx.AsyncClient(timeout=60.0) as client:
        async def one(i: int) -> None:
            nonlocal errors
            async with gate:
                started = time.perf_counter()
                try:
                    response = await client.post(url, json=body(i, repeat_every, offset),
                                                 headers={"authorization": "Bearer load"})
                    if response.status_code != 200:
                        errors += 1
                except httpx.HTTPError:
                    errors += 1
                latencies.append((time.perf_counter() - started) * 1000)

        started = time.perf_counter()
        await asyncio.gather(*(one(i) for i in range(n)))
        elapsed = time.perf_counter() - started

    ordered = sorted(latencies)
    def pct(q: float) -> float:
        idx = min(len(ordered) - 1, max(0, int(round(q * (len(ordered) - 1)))))
        return round(ordered[idx], 2)

    return {"concurrency": concurrency, "requests": n, "errors": errors,
            "throughput_rps": round(n / elapsed, 2),
            "p50_ms": pct(0.5), "p95_ms": pct(0.95), "p99_ms": pct(0.99)}


def main() -> None:
    with stack(latency_ms=20, gateway_env=NO_LIMIT) as (gw, up):
        url = f"{gw}/v1/chat/completions"
        sweep = [asyncio.run(level(url, c, PER_LEVEL, None, offset=index * PER_LEVEL))
                 for index, c in enumerate(LEVELS)]
        unique_metrics = httpx.get(f"{gw}/metrics", timeout=10).json()
        # Cache phases: 200 requests over 10 distinct prompts, so 190 are repeats.
        # Sequential first, where coalescing cannot help and the hit rate is the
        # cache's own; then concurrent, where identical in-flight calls coalesce.
        seq_before = httpx.get(f"{gw}/metrics", timeout=10).json()["cache"]
        cache_sequential = asyncio.run(level(url, 1, 200, repeat_every=10, offset=1_000_000))
        seq_after = httpx.get(f"{gw}/metrics", timeout=10).json()["cache"]
        cache_phase = asyncio.run(level(url, 8, 200, repeat_every=10, offset=2_000_000))
        cache_metrics = httpx.get(f"{gw}/metrics", timeout=10).json()
    report = {
        "machine": machine_info(),
        "upstream_latency_ms": 20,
        "sweep": sweep,
        "unique_prompts": {"cache": unique_metrics["cache"]},
        "cache_sequential": {
            **cache_sequential,
            "hits": seq_after["hits"] - seq_before["hits"],
            "misses": seq_after["misses"] - seq_before["misses"],
            "hit_rate": round((seq_after["hits"] - seq_before["hits"]) /
                              max(1, (seq_after["hits"] - seq_before["hits"]) +
                                  (seq_after["misses"] - seq_before["misses"])), 4),
        },
        "cache_concurrent": {**cache_phase, "cache": cache_metrics["cache"]},
    }
    Path("evidence/load.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
