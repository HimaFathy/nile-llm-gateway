from nile_gateway.shared import SharedStore


def store(tmp_path, **over):
    kwargs = dict(ttl_s=60, max_entries=4, fail_threshold=2, reset_s=0.05)
    kwargs.update(over)
    return SharedStore(str(tmp_path / "shared.db"), **kwargs)


def test_two_instances_share_one_cache(tmp_path):
    a, b = store(tmp_path), store(tmp_path)
    a.cache_set("k", {"v": 1})
    assert b.cache_get("k") == {"v": 1}
    assert a.cache_stats()["shared"] is True


def test_shared_cache_expires(tmp_path):
    a = store(tmp_path, ttl_s=0.02)
    a.cache_set("k", {"v": 1})
    import time
    time.sleep(0.05)
    assert a.cache_get("k") is None


def test_shared_cache_evicts_least_recently_used(tmp_path):
    a = store(tmp_path, max_entries=2)
    a.cache_set("a", {"v": 1})
    a.cache_set("b", {"v": 2})
    a.cache_get("a")
    a.cache_set("c", {"v": 3})
    assert a.cache_get("b") is None
    assert a.cache_get("a") == {"v": 1}


def test_shared_breaker_opens_for_every_instance(tmp_path):
    a, b = store(tmp_path), store(tmp_path)
    assert b.breaker_allow()
    a.breaker_failure()
    a.breaker_failure()
    assert b.breaker_state() == "open"
    assert b.breaker_allow() is False
    a.breaker_success()
    assert b.breaker_state() == "closed"
