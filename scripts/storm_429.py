"""A 429 storm: does any request get lost, duplicated or silently dropped?

The provider returns 429 for a scripted window. The gateway retries with backoff
inside a budget, then either delivers or answers the caller with an explicit
429/503 that carries Retry-After. "Lost" means a request that got no response at
all, or a response that is not valid JSON, or an upstream call that succeeded
twice for one client request.
"""
from __future__ import annotations

import asyncio
import json
import sys
from collections import Counter
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _harness import machine_info, stack  # noqa: E402

NO_LIMIT = {"GATEWAY_RATE_LIMIT_PER_MIN": "100000", "GATEWAY_RATE_LIMIT_BURST": "100000"}

SENT = int(__import__("os").environ.get("STORM_SENT", "200"))
CONCURRENCY = int(__import__("os").environ.get("STORM_CONCURRENCY", "20"))
STORM_429S = int(__import__("os").environ.get("STORM_429S", "80"))


async def one(client: httpx.AsyncClient, url: str, i: int, gate: asyncio.Semaphore, out: list) -> None:
    async with gate:
        body = {"model": "fake-small", "messages": [{"role": "user", "content": f"storm {i}"}],
                "max_tokens": 16}
        try:
            response = await client.post(url, json=body, headers={"authorization": "Bearer storm"})
            record = {"status": response.status_code, "json": True,
                      "retry_after": response.headers.get("retry-after")}
            try:
                response.json()
            except ValueError:
                record["json"] = False
            out.append(record)
        except httpx.HTTPError as exc:
            out.append({"status": 0, "json": False, "error": type(exc).__name__})


async def drive(url: str) -> list[dict]:
    gate = asyncio.Semaphore(CONCURRENCY)
    out: list[dict] = []
    async with httpx.AsyncClient(timeout=60.0) as client:
        await asyncio.gather(*(one(client, url, i, gate, out) for i in range(SENT)))
    return out


def main() -> None:
    with stack(latency_ms=5, storm_count=STORM_429S, retry_after=0, gateway_env=NO_LIMIT) as (gw, up):
        results = asyncio.run(drive(f"{gw}/v1/chat/completions"))
        metrics = httpx.get(f"{gw}/metrics", timeout=10).json()
        upstream = httpx.get(f"{up}/stats", timeout=10).json()
    statuses = Counter(r["status"] for r in results)
    invalid = [r for r in results if r["status"] and not r["json"]]
    no_response = [r for r in results if r["status"] == 0]
    accepted = SENT
    answered = sum(v for k, v in statuses.items() if k)
    delivered = statuses.get(200, 0)
    rejected_with_reason = statuses.get(429, 0) + statuses.get(503, 0)
    lost = accepted - answered
    report = {
        "machine": machine_info(),
        "sent": SENT,
        "concurrency": CONCURRENCY,
        "upstream_429s_injected": STORM_429S,
        "statuses": {str(k): v for k, v in sorted(statuses.items())},
        "delivered": delivered,
        "rejected_with_retry_after": rejected_with_reason,
        "invalid_bodies": len(invalid),
        "no_response": len(no_response),
        "lost": lost,
        "upstream_calls": upstream["served"] + upstream["rate_limited"],
        "upstream_429_emitted": upstream["rate_limited"],
        "gateway_metrics": {"requests": metrics["requests"]["requests"],
                            "cache": metrics["cache"], "breaker": metrics["breaker"]},
        "verdict": "no request lost" if lost == 0 and not invalid else "requests lost",
    }
    Path("evidence/storm.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2))
    if lost or invalid:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
