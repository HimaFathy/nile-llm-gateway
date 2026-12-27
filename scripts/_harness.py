"""Start the fake provider and the gateway, wait for them, and stop them cleanly."""
from __future__ import annotations

import contextlib
import os
import platform
import socket
import subprocess
import sys
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parents[1]


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def wait_for(url: str, timeout: float = 20.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if httpx.get(url, timeout=1.0).status_code < 500:
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.1)
    raise RuntimeError(f"service did not start: {url}")


def machine_info() -> dict:
    cpu = "unknown"
    try:
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("model name"):
                cpu = line.split(":", 1)[1].strip()
                break
    except OSError:
        pass
    return {
        "cpu": cpu,
        "cpu_count": os.cpu_count(),
        "python": platform.python_version(),
        "platform": platform.platform(),
    }


@contextlib.contextmanager
def stack(latency_ms: float = 20, storm_count: int = 0, retry_after: float = 0.0,
          gateway_env: dict | None = None, gateways: int = 1):
    up_port = free_port()
    gw_ports = [free_port() for _ in range(gateways)]
    env_up = {**os.environ, "FAKE_LATENCY_MS": str(latency_ms),
              "FAKE_STORM_COUNT": str(storm_count), "FAKE_RETRY_AFTER": str(retry_after)}
    procs = [subprocess.Popen([sys.executable, "-m", "uvicorn", "scripts.fake_upstream:app",
                               "--port", str(up_port), "--log-level", "warning"],
                              cwd=ROOT, env=env_up)]
    for port in gw_ports:
        env_gw = {**os.environ,
                  "GATEWAY_UPSTREAM_URL": f"http://127.0.0.1:{up_port}/v1/chat/completions",
                  "PYTHONPATH": str(ROOT / "src"),
                  **(gateway_env or {})}
        procs.append(subprocess.Popen(
            [sys.executable, "-m", "uvicorn", "nile_gateway.app:app_factory",
             "--factory", "--port", str(port), "--log-level", "warning"], cwd=ROOT, env=env_gw))
    urls = [f"http://127.0.0.1:{port}" for port in gw_ports]
    try:
        wait_for(f"http://127.0.0.1:{up_port}/stats")
        for url in urls:
            wait_for(f"{url}/healthz")
        yield (urls[0] if gateways == 1 else urls), f"http://127.0.0.1:{up_port}"
    finally:
        for proc in procs:
            proc.terminate()
        for proc in procs:
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
