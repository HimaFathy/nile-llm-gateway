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
from fastapi.responses import JSONResponse, StreamingResponse

from .breaker import CircuitBreaker
from .cache import TTLCache, cache_key
from .config import Settings
from .metrics import Metrics
from .ratelimit import TokenBucket
from .shared import SharedStore
from .upstream import Upstream


class _SharedCache:
    """The TTLCache interface backed by the shared store."""

    def __init__(self, store: SharedStore):
        self.store = store

    def get(self, key):
        return self.store.cache_get(key)

    def set(self, key, value):
        self.store.cache_set(key, value)

    def stats(self) -> dict:
        return self.store.cache_stats()


class _SharedBreaker:
    """The CircuitBreaker interface backed by the shared store."""

    def __init__(self, store: SharedStore):
        self.store = store

    def allow(self) -> bool:
        return self.store.breaker_allow()

    def record_success(self) -> None:
        self.store.breaker_success()

    def record_failure(self) -> None:
        self.store.breaker_failure()

    @property
    def state(self) -> str:
        return self.store.breaker_state()

    @property
    def opened_total(self) -> int:
        return self.store.breaker_opened_total()


class Gateway:
    def __init__(self, settings: Settings):
        self.settings = settings
        if settings.shared_db:
            store = SharedStore(settings.shared_db, settings.cache_ttl_s,
                                settings.cache_max_entries, settings.breaker_fail_threshold,
                                settings.breaker_reset_s)
            self.cache = _SharedCache(store)
            self.breaker = _SharedBreaker(store)
        else:
            self.cache = TTLCache(settings.cache_ttl_s, settings.cache_max_entries)
            self.breaker = CircuitBreaker(settings.breaker_fail_threshold, settings.breaker_reset_s)
        self.bucket = TokenBucket(settings.rate_limit_per_min, settings.rate_limit_burst)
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

    # ------------------------------------------------------------------ streaming
    async def stream(self, body: dict, headers: dict) -> tuple[int, dict, object]:
        """Proxy a server-sent-event stream chunk by chunk.

        The gateway holds the upstream connection open and forwards bytes as
        they arrive, so time-to-first-token through the gateway is the
        upstream's own plus one chunk. If the client goes away, the generator is
        cancelled and the upstream response is closed with it, which is what
        stops a chat UI's abandoned streams from billing.
        """
        self.metrics.incr("stream_accepted")
        client = _client_id(headers)
        allowed, retry_after = self.bucket.allow(client)
        if not allowed:
            self.metrics.incr("rejected_rate_limit")
            return 429, {"error": {"type": "rate_limited"}}, {
                "retry-after": f"{max(1, round(retry_after))}"}
        if not self.breaker.allow():
            self.metrics.incr("rejected_breaker_open")
            return 503, {"error": {"type": "upstream_unavailable"}}, {
                "retry-after": f"{max(1, round(self.settings.breaker_reset_s))}"}

        async def body_stream():
            started = time.perf_counter()
            first = None
            try:
                async with self.upstream.stream(body, headers) as response:
                    if response.status_code >= 400:
                        raw = await response.aread()
                        self.breaker.record_failure()
                        self.metrics.incr("upstream_error")
                        yield raw
                        return
                    self.breaker.record_success()
                    async for chunk in response.aiter_raw():
                        if first is None:
                            first = time.perf_counter()
                            self.metrics.observe_stream_ttfb((first - started) * 1000)
                        yield chunk
                    self.metrics.incr("stream_delivered")
            except (asyncio.CancelledError, GeneratorExit):
                # The client hung up. Closing is the point; do not mask it.
                self.metrics.incr("stream_cancelled")
                raise
            finally:
                self.metrics.observe((time.perf_counter() - started) * 1000)

        return 200, {"stream": body_stream()}, {"x-gateway-stream": "1"}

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
        if body.get("stream"):
            status, payload, headers = await gateway.stream(body, dict(request.headers))
            if status != 200:
                return JSONResponse(payload, status_code=status, headers=headers)
            return StreamingResponse(payload["stream"], media_type="text/event-stream",
                                     headers={"cache-control": "no-cache",
                                              "x-accel-buffering": "no", **headers})
        status, payload, headers = await gateway.handle(body, dict(request.headers))
        return JSONResponse(payload, status_code=status, headers=headers)

    return app


def app_factory() -> FastAPI:
    """Entry point for `uvicorn nile_gateway.app:app_factory --factory`."""
    return create_app(Settings())
