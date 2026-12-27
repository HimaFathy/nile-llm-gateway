"""The provider call, with retries that respect the provider's own backpressure."""
from __future__ import annotations

import asyncio
import random
import time
from dataclasses import dataclass

from contextlib import asynccontextmanager

import httpx

from .config import Settings

RETRYABLE_STATUS = {408, 409, 425, 429, 500, 502, 503, 504}


@dataclass
class UpstreamResult:
    status: int
    body: dict
    attempts: int
    retry_after_s: float | None = None
    error: str | None = None


class Upstream:
    def __init__(self, settings: Settings):
        self.settings = settings
        self._client = httpx.AsyncClient(
            timeout=httpx.Timeout(settings.request_timeout_s, connect=settings.connect_timeout_s),
            limits=httpx.Limits(max_connections=200, max_keepalive_connections=50),
        )

    async def aclose(self) -> None:
        await self._client.aclose()

    def _headers(self, incoming: dict) -> dict:
        key = self.settings.upstream_key or incoming.get("authorization", "")
        headers = {"content-type": "application/json"}
        if key:
            headers["authorization"] = key if key.lower().startswith("bearer ") else f"Bearer {key}"
        return headers

    def _backoff(self, attempt: int, retry_after: float | None) -> float:
        if retry_after is not None:
            return min(retry_after, self.settings.backoff_cap_s)
        base = self.settings.backoff_base_s * (2 ** (attempt - 1))
        return min(self.settings.backoff_cap_s, base * (0.5 + random.random()))

    @asynccontextmanager
    async def stream(self, body: dict, incoming_headers: dict):
        """Open a streaming completion.

        No retries here: once the first byte has reached the client, a retry
        would duplicate output the caller already saw. The caller gets the raw
        response and decides what to do with a non-200 status.
        """
        request = self._client.build_request(
            "POST", self.settings.upstream_url, json=body, headers=self._headers(incoming_headers))
        response = await self._client.send(request, stream=True)
        try:
            yield response
        finally:
            await response.aclose()

    async def complete(self, body: dict, incoming_headers: dict) -> UpstreamResult:
        deadline = time.monotonic() + self.settings.retry_budget_s
        attempts = 0
        last: UpstreamResult | None = None
        while attempts < self.settings.max_attempts:
            attempts += 1
            try:
                response = await self._client.post(
                    self.settings.upstream_url, json=body, headers=self._headers(incoming_headers))
            except httpx.TimeoutException:
                last = UpstreamResult(504, {"error": {"type": "upstream_timeout"}}, attempts,
                                      error="timeout")
            except httpx.HTTPError as exc:
                last = UpstreamResult(502, {"error": {"type": "upstream_unreachable",
                                                      "detail": type(exc).__name__}}, attempts,
                                      error="unreachable")
            else:
                retry_after = _retry_after(response)
                if response.status_code < 400:
                    try:
                        return UpstreamResult(response.status_code, response.json(), attempts)
                    except ValueError:
                        return UpstreamResult(502, {"error": {"type": "upstream_bad_json"}}, attempts,
                                              error="bad json")
                last = UpstreamResult(response.status_code, _safe_json(response), attempts,
                                      retry_after_s=retry_after)
                if response.status_code not in RETRYABLE_STATUS:
                    return last
            if attempts >= self.settings.max_attempts:
                break
            delay = self._backoff(attempts, last.retry_after_s if last else None)
            if time.monotonic() + delay > deadline:
                break
            await asyncio.sleep(delay)
        return last or UpstreamResult(502, {"error": {"type": "upstream_unknown"}}, attempts)


def _retry_after(response: httpx.Response) -> float | None:
    raw = response.headers.get("retry-after")
    if not raw:
        return None
    try:
        return max(0.0, float(raw))
    except ValueError:
        return None


def _safe_json(response: httpx.Response) -> dict:
    try:
        payload = response.json()
    except ValueError:
        return {"error": {"type": "upstream_error", "status": response.status_code}}
    return payload if isinstance(payload, dict) else {"error": {"type": "upstream_error"}}
