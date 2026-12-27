"""Streaming: time to first byte and cancellation, direct vs through the gateway."""
from __future__ import annotations

import asyncio
import json
import os
import statistics
import sys
import time
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _harness import machine_info, stack  # noqa: E402

NO_LIMIT = {"GATEWAY_RATE_LIMIT_PER_MIN": "100000", "GATEWAY_RATE_LIMIT_BURST": "100000"}
N = int(os.environ.get("STREAM_N", "30"))
CHUNKS = int(os.environ.get("FAKE_STREAM_CHUNKS", "8"))


def payload(i: int) -> dict:
    return {"model": "fake-small", "stream": True,
            "messages": [{"role": "user", "content": f"stream {i}"}]}


async def one(client: httpx.AsyncClient, url: str, i: int) -> dict:
    started = time.perf_counter()
    first = None
    chunks = 0
    async with client.stream("POST", url, json=payload(i),
                             headers={"authorization": "Bearer stream"}) as response:
        async for _ in response.aiter_raw():
            if first is None:
                first = time.perf_counter()
            chunks += 1
    return {"ttfb_ms": (first - started) * 1000 if first else None,
            "total_ms": (time.perf_counter() - started) * 1000,
            "chunks": chunks}


async def measure(url: str, n: int) -> dict:
    async with httpx.AsyncClient(timeout=30.0) as client:
        await one(client, url, -1)                      # warm up
        results = [await one(client, url, i) for i in range(n)]
    ttfb = [r["ttfb_ms"] for r in results if r["ttfb_ms"] is not None]
    total = [r["total_ms"] for r in results]
    return {"runs": n, "chunks_per_run": sorted({r["chunks"] for r in results}),
            "ttfb_ms_p50": round(statistics.median(ttfb), 2),
            "ttfb_ms_p95": round(sorted(ttfb)[int(0.95 * (len(ttfb) - 1))], 2),
            "total_ms_p50": round(statistics.median(total), 2)}


async def cancel_midway(url: str) -> int:
    """Open a stream, read two chunks, hang up; return chunks read."""
    async with httpx.AsyncClient(timeout=30.0) as client:
        read = 0
        async with client.stream("POST", url, json=payload(999),
                                 headers={"authorization": "Bearer stream"}) as response:
            async for _ in response.aiter_raw():
                read += 1
                if read == 2:
                    break
    return read


def main() -> None:
    with stack(latency_ms=5, gateway_env=NO_LIMIT) as (gw, up):
        gw_url = f"{gw}/v1/chat/completions"
        up_url = f"{up}/v1/chat/completions"
        direct = asyncio.run(measure(up_url, N))
        gateway = asyncio.run(measure(gw_url, N))
        read_before_cancel = asyncio.run(cancel_midway(gw_url))
        time.sleep(0.2)
        metrics = httpx.get(f"{gw}/metrics", timeout=10).json()
    report = {
        "machine": machine_info(),
        "chunks_per_stream": CHUNKS,
        "direct": direct,
        "gateway": gateway,
        "overhead_ttfb_ms": round(gateway["ttfb_ms_p50"] - direct["ttfb_ms_p50"], 2),
        "overhead_total_ms": round(gateway["total_ms_p50"] - direct["total_ms_p50"], 2),
        "cancellation": {
            "chunks_read_before_hangup": read_before_cancel,
            "gateway_stream_cancelled": metrics["requests"]["requests"].get("stream_cancelled", 0),
            "gateway_stream_delivered": metrics["requests"]["requests"].get("stream_delivered", 0),
        },
    }
    Path("evidence/stream.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
