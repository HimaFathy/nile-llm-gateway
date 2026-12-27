import time

from nile_gateway.breaker import CircuitBreaker
from nile_gateway.cache import TTLCache, cache_key
from nile_gateway.metrics import Metrics
from nile_gateway.ratelimit import TokenBucket


def test_cache_key_is_stable_and_ignores_irrelevant_fields():
    a = {"model": "m", "messages": [{"role": "user", "content": "hi"}], "max_tokens": 8}
    b = {"max_tokens": 8, "messages": [{"role": "user", "content": "hi"}], "model": "m",
         "user": "someone", "request_id": "abc"}
    assert cache_key(a) == cache_key(b)


def test_cache_key_refuses_non_deterministic_requests():
    body = {"model": "m", "messages": [], "temperature": 0.7}
    assert cache_key(body) is None


def test_cache_hit_miss_and_expiry():
    cache = TTLCache(ttl_s=0.05, max_entries=2)
    cache.set("k", {"v": 1})
    assert cache.get("k") == {"v": 1}
    time.sleep(0.06)
    assert cache.get("k") is None
    stats = cache.stats()
    assert stats["hits"] == 1 and stats["misses"] == 1


def test_cache_evicts_least_recently_used():
    cache = TTLCache(ttl_s=60, max_entries=2)
    cache.set("a", {"v": 1})
    cache.set("b", {"v": 2})
    cache.get("a")
    cache.set("c", {"v": 3})
    assert cache.get("b") is None
    assert cache.get("a") == {"v": 1}
    assert cache.stats()["evictions"] == 1


def test_token_bucket_allows_burst_then_limits():
    bucket = TokenBucket(per_minute=60, burst=2)
    assert bucket.allow("c")[0] is True
    assert bucket.allow("c")[0] is True
    allowed, retry_after = bucket.allow("c")
    assert allowed is False and retry_after > 0


def test_breaker_opens_then_half_opens_after_reset():
    breaker = CircuitBreaker(fail_threshold=2, reset_s=0.05)
    assert breaker.state == "closed" and breaker.allow()
    breaker.record_failure()
    breaker.record_failure()
    assert breaker.state == "open" and not breaker.allow()
    time.sleep(0.06)
    assert breaker.state == "half_open" and breaker.allow()
    breaker.record_success()
    assert breaker.state == "closed"


def test_metrics_percentiles_and_inflight_peak():
    metrics = Metrics()
    for value in (1, 2, 3, 4, 5):
        metrics.observe(value)
    metrics.enter()
    metrics.enter()
    metrics.leave()
    snapshot = metrics.snapshot()
    assert snapshot["latency_ms"]["p50"] == 3.0
    assert snapshot["peak_inflight"] == 2
    assert snapshot["inflight"] == 1
