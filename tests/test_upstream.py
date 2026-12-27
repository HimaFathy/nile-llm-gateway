import asyncio

import httpx
import pytest

from nile_gateway.config import Settings
from nile_gateway.upstream import Upstream


def upstream_with(handler, **over) -> Upstream:
    base = dict(upstream_url="http://provider.test/v1/chat/completions",
                backoff_base_s=0.0, backoff_cap_s=0.0, retry_budget_s=5.0)
    base.update(over)
    settings = Settings(**base)
    upstream = Upstream(settings)
    upstream._client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    return upstream


def test_retries_a_429_then_succeeds():
    calls = {"n": 0}

    def handler(request):
        calls["n"] += 1
        if calls["n"] == 1:
            return httpx.Response(429, json={"error": "slow down"}, headers={"retry-after": "0"})
        return httpx.Response(200, json={"id": "ok"})

    result = asyncio.run(upstream_with(handler).complete({"messages": []}, {}))
    assert result.status == 200 and result.attempts == 2
    assert result.body["id"] == "ok"


def test_gives_up_after_the_attempt_cap():
    def handler(request):
        return httpx.Response(503, json={"error": "unavailable"})

    result = asyncio.run(upstream_with(handler, max_attempts=3).complete({"messages": []}, {}))
    assert result.status == 503 and result.attempts == 3


def test_a_400_is_not_retried():
    calls = {"n": 0}

    def handler(request):
        calls["n"] += 1
        return httpx.Response(400, json={"error": "bad request"})

    result = asyncio.run(upstream_with(handler).complete({"messages": []}, {}))
    assert result.status == 400 and result.attempts == 1 and calls["n"] == 1


def test_a_timeout_is_reported_as_504_after_retries():
    def handler(request):
        raise httpx.ReadTimeout("slow", request=request)

    result = asyncio.run(upstream_with(handler, max_attempts=2).complete({"messages": []}, {}))
    assert result.status == 504 and result.attempts == 2


def test_the_retry_budget_stops_a_long_wait():
    # Retry-After longer than the budget: the loop must give up immediately
    # instead of sleeping past the caller's patience.
    def handler(request):
        return httpx.Response(429, json={"error": "later"}, headers={"retry-after": "30"})

    started = asyncio.get_event_loop_policy().new_event_loop().time()
    result = asyncio.run(upstream_with(handler, retry_budget_s=0.5, backoff_cap_s=5.0)
                         .complete({"messages": []}, {}))
    assert result.status == 429
    assert result.attempts == 1


def test_the_upstream_key_from_settings_is_used():
    seen = {}

    def handler(request):
        seen["auth"] = request.headers.get("authorization")
        return httpx.Response(200, json={})

    asyncio.run(upstream_with(handler, upstream_key="secret-key").complete({"messages": []}, {}))
    assert seen["auth"] == "Bearer secret-key"


def test_a_bad_json_body_is_a_502():
    def handler(request):
        return httpx.Response(200, content=b"not json")

    result = asyncio.run(upstream_with(handler).complete({"messages": []}, {}))
    assert result.status == 502
