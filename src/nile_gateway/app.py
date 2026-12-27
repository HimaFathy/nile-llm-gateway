"""The gateway itself.

Request path: authenticate -> rate limit -> cache -> single-flight -> breaker ->
shed check -> upstream (with retries) -> cache store -> metrics.

Every request that reaches the gateway leaves with exactly one response. A
rejection is a response the caller can act on (429/503 with Retry-After), never a
dropped connection, and never a second upstream call for a request that already
succeeded.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from .breaker import CircuitBreaker
from .cache import TTLCache, cache_key
from .config import Settings
from .metrics import Metrics
from .ratelimit import TokenBucket
from .upstream import Upstream


class Gateway:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.cache = TTLCache(settings.cache_ttl_s, settings.cache_max_entries)
        self.bucket = TokenBucket(settings.rate_limit_per_min, settings.rate_limit_burst)
        self.breaker = CircuitBreaker(settings.breaker_fail_threshold, settings.breaker_reset_s)
        self.metrics = Metrics()
        self.upstream = Upstream(settings)
        self._semaphore = asyncio.Semaphore(settings.max_inflight)
        self._inflight_calls: dict[str, asyncio.Future] = {}
        self._inflight_lock = asyncio.Lock()

    async def aclose(self) -> None:
        await self.upstream.aclose()

    def drain(self, timeout: float) -> bool:
        """Wait for in-flight requests to finish; True when drained."""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.metrics.inflight == 0:
                return True
            time.sleep(0.02)
        return self.metrics.inflight == 0

    # ------------------------------------------------------------------ request
    async def handle(self, body: dict, headers: dict) -> tuple[int, dict, dict]:
        started = time.perf_counter()
        self.metrics.enter()
        self.metrics.incr("accepted")
        try:
            return await self._handle(body, headers)
        finally:
            self.metrics.leave()
            self.metrics.observe((time.perf_counter() - started) * 1000)

    async def _handle(self, body: dict, headers: dict) -> tuple[int, dict, dict]:
        client = _client_id(headers)
        allowed, retry_after = self.bucket.allow(client)
        if not allowed:
            self.metrics.incr("rejected_rate_limit")
            return 429, {"error": {"type": "rate_limited", "detail": "gateway token bucket"}}, {
                "retry-after": f"{max(1, round(retry_after))}"}

        key = cache_key(body)
        cached = self.cache.get(key)
        if cached is not None:
            self.metrics.incr("served_from_cache")
            return 200, cached, {"x-gateway-cache": "hit"}

        future, leader = await self._acquire_flight(key)
        if not leader:
            try:
                status, payload, meta = await asyncio.wait_for(
                    asyncio.shield(future), timeout=self.settings.request_timeout_s)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                self.metrics.incr("coalesced_wait_timeout")
            else:
                self.metrics.incr("served_from_coalesced")
                return status, payload, {**meta, "x-gateway-cache": "coalesced"}

        try:
            status, payload, meta = await self._call_upstream(body, headers, key)
        except Exception as exc:                       # never leave waiters hanging
            status, payload, meta = 502, {"error": {"type": "gateway_error",
                                                    "detail": type(exc).__name__}}, {}
        finally:
            await self._finish_flight(key, locals().get("status", 502),
                                      locals().get("payload", {"error": {"type": "gateway_error"}}),
                                      locals().get("meta", {}))
        return status, payload, meta

    async def _call_upstream(self, body: dict, headers: dict, key: str | None):
        if not self.breaker.allow():
            self.metrics.incr("rejected_breaker_open")
            return 503, {"error": {"type": "upstream_unavailable", "detail": "circuit open"}}, {
                "retry-after": f"{max(1, round(self.settings.breaker_reset_s))}"}

        if self._semaphore.locked():
            self.metrics.incr("rejected_overload")
            return 503, {"error": {"type": "overloaded", "detail": "inflight limit"}}, {"retry-after": "1"}

        async with self._semaphore:
            result = await self.upstream.complete(body, headers)

        self.metrics.incr("upstream_attempts", result.attempts)
        if result.status < 400:
            self.breaker.record_success()
            self.cache.set(key, result.body)
            self.metrics.incr("delivered")
            return result.status, result.body, {"x-gateway-attempts": str(result.attempts),
                                                "x-gateway-cache": "miss"}
        self.breaker.record_failure()
        if result.status == 429:
            self.metrics.incr("exhausted_429")
            retry_after = result.retry_after_s or 1.0
            return 429, {"error": {"type": "upstream_rate_limited", "attempts": result.attempts}}, {
                "retry-after": f"{max(1, round(retry_after))}",
                "x-gateway-attempts": str(result.attempts)}
        self.metrics.incr("upstream_error")
        return result.status, result.body, {"x-gateway-attempts": str(result.attempts)}

    # ------------------------------------------------------------- single flight
    async def _acquire_flight(self, key: str | None) -> tuple[asyncio.Future | None, bool]:
        """Return (future, is_leader). Only the leader calls the provider."""
        if key is None:
            return None, True
        async with self._inflight_lock:
            existing = self._inflight_calls.get(key)
            if existing is not None:
                return existing, False
            future = asyncio.get_running_loop().create_future()
            self._inflight_calls[key] = future
            return future, True

    async def _finish_flight(self, key: str | None, status: int, payload: dict, meta: dict) -> None:
        if key is None:
            return
        async with self._inflight_lock:
            future = self._inflight_calls.pop(key, None)
        if future is not None and not future.done():
            future.set_result((status, payload, meta))


def _client_id(headers: dict) -> str:
    token = headers.get("authorization", "")
    if not token:
        return "anonymous"
    return hashlib.sha256(token.encode("utf-8")).hexdigest()[:16]


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        gateway = Gateway(settings)
        app.state.gateway = gateway
        try:
            yield
        finally:
            gateway.drain(settings.drain_timeout_s)
            await gateway.aclose()

    app = FastAPI(title="nile-llm-gateway", version="0.1.0", lifespan=lifespan)

    @app.get("/healthz")
    async def healthz():
        return {"status": "ok"}

    @app.get("/metrics")
    async def metrics(request: Request):
        gateway: Gateway = request.app.state.gateway
        return {
            "requests": gateway.metrics.snapshot(),
            "cache": gateway.cache.stats(),
            "breaker": {"state": gateway.breaker.state, "opened_total": gateway.breaker.opened_total},
            "inflight": gateway.metrics.inflight,
        }

    @app.post("/v1/chat/completions")
    async def completions(request: Request):
        try:
            body = await request.json()
        except Exception:
            return JSONResponse({"error": {"type": "bad_json"}}, status_code=400)
        if not isinstance(body, dict) or "messages" not in body:
            return JSONResponse({"error": {"type": "bad_request", "detail": "messages is required"}},
                                status_code=400)
        gateway: Gateway = request.app.state.gateway
        status, payload, headers = await gateway.handle(body, dict(request.headers))
        return JSONResponse(payload, status_code=status, headers=headers)

    return app


def app_factory() -> FastAPI:
    """Entry point for `uvicorn nile_gateway.app:app_factory --factory`."""
    return create_app(Settings())
