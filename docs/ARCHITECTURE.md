# Architecture

```
client ─▶ token bucket ─▶ cache ─▶ single flight ─▶ breaker ─▶ shed ─▶ upstream
             │              │            │             │        │        │
           429            200 hit      one call       503      503    retries
        +Retry-After               for identical   +Retry-After        with budget
```

## Decisions that are easy to get wrong

**Cache only deterministic requests.** A request with `temperature > 0` is never
cached, because the provider is allowed to answer differently and a cache would
change behaviour rather than save work.

**Coalesce, do not queue.** Identical in-flight requests share one upstream call.
The leader publishes its result to the waiters, so a burst of the same prompt
costs one provider call. This is safe precisely because it only applies where the
request is deterministic.

**Retry inside a budget, and honour `Retry-After`.** Retries are for 408, 409,
425, 429, 5xx, and connection errors. The loop stops at the attempt cap or when
the next backoff would pass the time budget, whichever comes first.

**Streams are not retried and not cached.** After the first byte reaches the
client, a retry would duplicate output the caller already saw. A stream that dies
mid-flight reaches the client truncated, and the README says so.

**Invariants of the state model.** The cache and the breaker are the only shared
state. In one process they are in memory; with `GATEWAY_SHARED_DB` they live in a
SQLite file so replicas share one hit rate and one view of provider health. The
token buckets and the single-flight table stay per process, which is a real
limitation and is listed as one.

## What each file owns

| file | owns |
| --- | --- |
| `config.py` | every knob, from the environment, no secrets in code |
| `cache.py` | TTL + LRU, deterministic requests only |
| `ratelimit.py` | per-client token bucket |
| `breaker.py` | closed / open / half-open |
| `upstream.py` | the provider call, backoff, streaming |
| `shared.py` | the cache and breaker in SQLite, for more than one process |
| `app.py` | the request path and the stream path |
| `metrics.py` | counters and latency percentiles |

## Load and failure behaviour

Under a 429 storm the gateway retries, then rejects with an explicit
`Retry-After`; it never drops a request. Under overload it sheds with 503 as soon
as the in-flight semaphore is full, rather than queueing: a queue would convert a
fast rejection into a slow one. Both are measured in `evidence/`.
