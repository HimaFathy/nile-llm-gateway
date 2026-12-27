"""What the gateway costs: the same requests, direct and through the gateway."""
from __future__ import annotations

import json
import statistics
import sys
import time
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _harness import machine_info, stack  # noqa: E402

NO_LIMIT = {"GATEWAY_RATE_LIMIT_PER_MIN": "100000", "GATEWAY_RATE_LIMIT_BURST": "100000"}

N = int(__import__("os").environ.get("BENCH_N", "200"))


def payload(i: int) -> dict:
    return {"model": "fake-small", "messages": [{"role": "user", "content": f"request {i}"}],
            "max_tokens": 16}


# The gateway side uses a different range so no request can be served from cache:
# this test measures the proxy's own cost, not its cache.


def run(url: str, n: int, offset: int = 0) -> list[float]:
    times = []
    with httpx.Client(timeout=30.0) as client:
        for i in range(offset, offset + n):
            started = time.perf_counter()
            response = client.post(url, json=payload(i),
                                   headers={"authorization": "Bearer bench"})
            response.raise_for_status()
            times.append((time.perf_counter() - started) * 1000)
    return times


def pct(values: list[float], q: float) -> float:
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, int(round(q * (len(ordered) - 1)))))
    return round(ordered[idx], 2)


def main() -> None:
    # The gateway's own rate limiter is set high here: this measures proxy cost,
    # not the limiter, which has its own test.
    with stack(latency_ms=20, gateway_env=NO_LIMIT) as (gw, up):
        run(f"{gw}/v1/chat/completions", 20)   # warm processes and the connection pool
        direct = run(f"{up}/v1/chat/completions", N)
        gateway = run(f"{gw}/v1/chat/completions", N, offset=10_000)
        metrics = httpx.get(f"{gw}/metrics", timeout=10).json()
    report = {
        "machine": machine_info(),
        "requests_per_side": N,
        "upstream_latency_ms": 20,
        "direct_ms": {"p50": pct(direct, 0.5), "p95": pct(direct, 0.95), "p99": pct(direct, 0.99),
                      "mean": round(statistics.mean(direct), 2)},
        "gateway_ms": {"p50": pct(gateway, 0.5), "p95": pct(gateway, 0.95), "p99": pct(gateway, 0.99),
                       "mean": round(statistics.mean(gateway), 2)},
        "overhead_ms": {
            "p50": round(pct(gateway, 0.5) - pct(direct, 0.5), 2),
            "p95": round(pct(gateway, 0.95) - pct(direct, 0.95), 2),
            "p99": round(pct(gateway, 0.99) - pct(direct, 0.99), 2),
        },
        "gateway_cache": metrics["cache"],
    }
    out = Path("evidence/overhead.json")
    out.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
