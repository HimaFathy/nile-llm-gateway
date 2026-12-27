"""Two gateway processes: does a shared cache actually share?

The client round-robins the same 10 prompts across both replicas. With a
per-process cache each replica only sees half the repeats; with the SQLite store
both see all of them.
"""
from __future__ import annotations

import asyncio
import json
import os
import random
import sys
import tempfile
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _harness import machine_info, stack  # noqa: E402

NO_LIMIT = {"GATEWAY_RATE_LIMIT_PER_MIN": "100000", "GATEWAY_RATE_LIMIT_BURST": "100000"}
PROMPTS = int(os.environ.get("SHARED_PROMPTS", "10"))
REPEATS = int(os.environ.get("SHARED_REPEATS", "10"))


def body(tag: int) -> dict:
    return {"model": "fake-small", "messages": [{"role": "user", "content": f"shared {tag}"}],
            "max_tokens": 16}


async def drive(urls: list[str], rounds: int) -> dict:
    hits = {"200": 0}
    rng = random.Random(11)          # fixed seed: the run is reproducible
    async with httpx.AsyncClient(timeout=30.0) as client:
        for _ in range(rounds):
            for tag in range(PROMPTS):
                # Round-robin per request, not per prompt: otherwise a prompt
                # always lands on the same replica and a per-process cache looks
                # as good as a shared one.
                # Random replica per request. Round-robin by position would
                # keep each prompt on one replica and make a per-process cache
                # look as good as a shared one.
                url = rng.choice(urls)
                response = await client.post(f"{url}/v1/chat/completions", json=body(tag),
                                             headers={"authorization": "Bearer shared"})
                hits["200" if response.status_code == 200 else str(response.status_code)] = \
                    hits.get("200" if response.status_code == 200 else str(response.status_code), 0) + 1
    return hits


def run_case(shared: bool) -> dict:
    shared_db = Path(tempfile.mkdtemp()) / "shared.db" if shared else None
    env = dict(NO_LIMIT)
    if shared:
        env["GATEWAY_SHARED_DB"] = str(shared_db)
    with stack(latency_ms=5, gateway_env=env, gateways=2) as (urls, up):
        asyncio.run(drive(urls, REPEATS))
        stats = [httpx.get(f"{url}/metrics", timeout=10).json() for url in urls]
        upstream = httpx.get(f"{up}/stats", timeout=10).json()
    caches = [s["cache"] for s in stats]
    total_hits = sum(c["hits"] for c in caches)
    total_misses = sum(c["misses"] for c in caches)
    return {
        "shared": shared,
        "replicas": len(urls),
        "prompts": PROMPTS,
        "requests": PROMPTS * REPEATS,
        "per_replica": caches,
        "hits": total_hits,
        "misses": total_misses,
        "hit_rate": round(total_hits / max(1, total_hits + total_misses), 4),
        "upstream_calls": upstream["served"],
    }


def main() -> None:
    per_process = run_case(shared=False)
    shared = run_case(shared=True)
    # The per-replica counters are global when the cache is shared, so the
    # honest hit rate comes from upstream calls, not from summing them.
    requests = PROMPTS * REPEATS
    for case in (per_process, shared):
        case["hit_rate_from_upstream"] = round(
            (requests - case["upstream_calls"]) / requests, 4)
    report = {
        "machine": machine_info(),
        "per_process_cache": per_process,
        "shared_cache": shared,
        "upstream_calls_saved": per_process["upstream_calls"] - shared["upstream_calls"],
    }
    Path("evidence/shared.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
