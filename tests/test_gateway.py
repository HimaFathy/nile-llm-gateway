import asyncio

import httpx

from nile_gateway.app import create_app
from nile_gateway.config import Settings
from nile_gateway.upstream import UpstreamResult

BODY = {"model": "fake", "messages": [{"role": "user", "content": "hello"}], "max_tokens": 8}


def settings(**over) -> Settings:
    base = dict(upstream_url="http://upstream.invalid/v1/chat/completions",
                rate_limit_per_min=600, rate_limit_burst=60)
    base.update(over)
    return Settings(**base)


async def _client(app):
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://gateway")


def run_with_app(app, scenario):
    """Run a scenario inside the app's lifespan so state.gateway exists."""
    async def main():
        async with app.router.lifespan_context(app):
            async with await _client(app) as client:
                return await scenario(client)

    return asyncio.run(main())


def post(client, body=None, headers=None):
    return client.post("/v1/chat/completions", json=body or BODY,
                       headers=headers or {"authorization": "Bearer test"})


def stub(monkeypatch, results):
    """Replace the provider call with a scripted sequence."""
    calls = {"n": 0}

    async def fake_complete(self, body, headers):
        index = min(calls["n"], len(results) - 1)
        calls["n"] += 1
        return results[index]

    monkeypatch.setattr("nile_gateway.upstream.Upstream.complete", fake_complete)
    return calls


def test_identical_request_is_served_from_cache(monkeypatch):
    calls = stub(monkeypatch, [UpstreamResult(200, {"id": "1", "choices": []}, 1)])
    app = create_app(settings())

    async def scenario(client):
        return await post(client), await post(client)

    first, second = run_with_app(app, scenario)
    assert first.status_code == 200 and first.headers["x-gateway-cache"] == "miss"
    assert second.headers["x-gateway-cache"] == "hit"
    assert calls["n"] == 1


def test_temperature_request_is_never_cached(monkeypatch):
    calls = stub(monkeypatch, [UpstreamResult(200, {"id": "1", "choices": []}, 1)])
    app = create_app(settings())
    body = {**BODY, "temperature": 0.9}

    async def scenario(client):
        await post(client, body)
        return await post(client, body)

    second = run_with_app(app, scenario)
    assert second.headers["x-gateway-cache"] == "miss"
    assert calls["n"] == 2


def test_upstream_429_is_passed_through_with_retry_after(monkeypatch):
    stub(monkeypatch, [UpstreamResult(429, {"error": {"type": "rate_limit_exceeded"}}, 4,
                                      retry_after_s=2.0)])
    app = create_app(settings())
    response = run_with_app(app, lambda client: post(client))
    assert response.status_code == 429
    assert response.headers["retry-after"] == "2"
    assert response.json()["error"]["type"] == "upstream_rate_limited"


def test_open_breaker_answers_503_without_calling_upstream(monkeypatch):
    calls = stub(monkeypatch, [UpstreamResult(500, {"error": {}}, 1)])
    app = create_app(settings(breaker_fail_threshold=1))

    async def scenario(client):
        await post(client)
        return await post(client, {**BODY, "messages": [{"role": "user", "content": "other"}]})

    second = run_with_app(app, scenario)
    assert second.status_code == 503
    assert second.headers["retry-after"]
    assert calls["n"] == 1


def test_concurrent_identical_requests_coalesce_into_one_upstream_call(monkeypatch):
    calls = {"n": 0}

    async def slow_complete(self, body, headers):
        calls["n"] += 1
        await asyncio.sleep(0.05)
        return UpstreamResult(200, {"id": "1", "choices": []}, 1)

    monkeypatch.setattr("nile_gateway.upstream.Upstream.complete", slow_complete)
    app = create_app(settings())

    async def scenario(client):
        return await asyncio.gather(*(post(client) for _ in range(5)))

    responses = run_with_app(app, scenario)
    assert all(r.status_code == 200 for r in responses)
    kinds = [r.headers.get("x-gateway-cache") for r in responses]
    assert kinds.count("miss") == 1
    assert kinds.count("coalesced") == 4
    assert calls["n"] == 1


def test_rate_limit_rejects_with_retry_after(monkeypatch):
    stub(monkeypatch, [UpstreamResult(200, {"id": "1", "choices": []}, 1)])
    app = create_app(settings(rate_limit_per_min=60, rate_limit_burst=1))

    async def scenario(client):
        await post(client)
        return await post(client, {**BODY, "messages": [{"role": "user", "content": "second"}]})

    second = run_with_app(app, scenario)
    assert second.status_code == 429
    assert second.json()["error"]["type"] == "rate_limited"


def test_missing_messages_is_a_400(monkeypatch):
    stub(monkeypatch, [UpstreamResult(200, {}, 1)])
    app = create_app(settings())
    response = run_with_app(app, lambda client: post(client, {"model": "fake"}))
    assert response.status_code == 400


def test_metrics_endpoint_reports_cache_and_breaker(monkeypatch):
    stub(monkeypatch, [UpstreamResult(200, {"id": "1", "choices": []}, 1)])
    app = create_app(settings())

    async def scenario(client):
        await post(client)
        return await client.get("/metrics")

    metrics = run_with_app(app, scenario).json()
    assert metrics["cache"]["stores"] == 1
    assert metrics["breaker"]["state"] == "closed"


def test_stream_is_passed_through_chunk_by_chunk(monkeypatch):
    from contextlib import asynccontextmanager

    chunks = [b"data: one\n\n", b"data: two\n\n", b"data: [DONE]\n\n"]

    class FakeResponse:
        status_code = 200

        async def aiter_raw(self):
            for chunk in chunks:
                yield chunk

        async def aread(self):
            return b""

    @asynccontextmanager
    async def fake_stream(self, body, headers):
        yield FakeResponse()

    monkeypatch.setattr("nile_gateway.upstream.Upstream.stream", fake_stream)
    app = create_app(settings())
    body = {**BODY, "stream": True}

    async def scenario(client):
        async with client.stream("POST", "/v1/chat/completions", json=body) as response:
            received = [chunk async for chunk in response.aiter_raw()]
            return response.status_code, received

    status, received = run_with_app(app, scenario)
    assert status == 200
    assert b"".join(received) == b"".join(chunks)


def test_streamed_response_is_not_cached(monkeypatch):
    from contextlib import asynccontextmanager

    class FakeResponse:
        status_code = 200

        async def aiter_raw(self):
            yield b"data: x\n\n"

        async def aread(self):
            return b""

    calls = {"n": 0}

    @asynccontextmanager
    async def fake_stream(self, body, headers):
        calls["n"] += 1
        yield FakeResponse()

    monkeypatch.setattr("nile_gateway.upstream.Upstream.stream", fake_stream)
    app = create_app(settings())
    body = {**BODY, "stream": True}

    async def scenario(client):
        for _ in range(2):
            async with client.stream("POST", "/v1/chat/completions", json=body) as response:
                _ = [chunk async for chunk in response.aiter_raw()]
        return await client.get("/metrics")

    metrics = run_with_app(app, scenario).json()
    assert calls["n"] == 2
    assert metrics["cache"]["stores"] == 0
    assert metrics["requests"]["requests"]["stream_delivered"] == 2


def test_stream_measures_time_to_first_byte(monkeypatch):
    from contextlib import asynccontextmanager

    class FakeResponse:
        status_code = 200

        async def aiter_raw(self):
            await asyncio.sleep(0.01)
            yield b"data: x\n\n"

        async def aread(self):
            return b""

    @asynccontextmanager
    async def fake_stream(self, body, headers):
        yield FakeResponse()

    monkeypatch.setattr("nile_gateway.upstream.Upstream.stream", fake_stream)
    app = create_app(settings())
    body = {**BODY, "stream": True}

    async def scenario(client):
        async with client.stream("POST", "/v1/chat/completions", json=body) as response:
            _ = [chunk async for chunk in response.aiter_raw()]
        return await client.get("/metrics")

    metrics = run_with_app(app, scenario).json()
    ttfb = metrics["requests"]["stream_ttfb_ms"]
    assert ttfb["count"] == 1
    assert ttfb["p50"] >= 5
