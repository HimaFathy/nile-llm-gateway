# nile-llm-gateway

A provider-fronting gateway for OpenAI-compatible chat completions: one endpoint
in front of an upstream model API, with caching, request coalescing, retries that
respect the provider's own backpressure, a circuit breaker, per-client rate
limiting, load shedding, metrics, and graceful drain.

Built from scratch. It contains no provider key, no internal hostname, no
company code and no worker or queue names: the upstream is configured through
`GATEWAY_UPSTREAM_URL`, and the measurement harness uses a local fake provider,
so every number below is reproducible without credentials or spend.

## Results

Measured on this machine: 1 vCPU, Intel Xeon 6975P-C, Python 3.10.12, Linux
7.3.4. Upstream is a local fake provider with a fixed 20 ms latency, so the
latency figures isolate the gateway's own cost.

| what | number | where |
| --- | --- | --- |
| added latency, p50 / p95 / p99 | **+2.55 / +2.70 / +2.97 ms** | `evidence/overhead.json` |
| cache hit rate, 200 requests over 10 prompts, sequential | **0.95** (190 hits, 10 misses) | `evidence/load.json` |
| cache-served latency, p50 / p95 | **1.42 / 2.41 ms** | `evidence/load.json` |
| requests lost in a 429 storm (200 sent, 80 upstream 429s) | **0** (186 delivered, 14 rejected with `Retry-After`) | `evidence/storm.json` |
| streaming time to first byte, direct vs gateway | 17.52 / 19.71 ms (**+2.19 ms**) | `evidence/stream.json` |
| streaming total, direct vs gateway | 125.03 / 129.43 ms (**+4.40 ms**) | `evidence/stream.json` |
| stream chunks forwarded intact | 9 of 9 per stream | `evidence/stream.json` |
| two replicas, per-process cache | 0.80 hit rate, **20** upstream calls for 100 requests | `evidence/shared.json` |
| two replicas, shared cache | 0.90 hit rate, **10** upstream calls | `evidence/shared.json` |
| throughput, concurrency 1 / 4 / 16 / 32 | 40 / 144 / 201 / 171 req/s | `evidence/load.json` |
| p95 latency, concurrency 1 / 4 / 16 / 32 | 25 / 32 / 137 / 376 ms | `evidence/load.json` |

Two things those numbers do not mean. The load test runs on a single shared
vCPU against a fake upstream, so the throughput ceiling is this container's, not
a production figure. And "zero loss" is defined precisely below: every request
that reached the gateway left with exactly one response, and no request that the
gateway accepted was dropped silently.

![A capture of a streamed completion and the metrics endpoint](docs/demo.gif)

*The GIF is a capture of a real streamed request and `GET /metrics` from a local
run against the fake provider, not a mock.*

## How it works

```
client ─▶ auth bucket ─▶ cache ─▶ single-flight ─▶ breaker ─▶ shed ─▶ upstream
              │            │            │             │         │        │
            429          200 hit      coalesced      503       503   retries with
          +Retry-After              into one call  +Retry-After +Retry-After backoff
```

- `config.py` - every knob from the environment, no secrets in code.
- `cache.py` - TTL + LRU on the SHA-256 of the canonical request. A request with
  `temperature > 0` is never cached: the provider is allowed to answer
  differently, so caching would change behaviour rather than save work.
- `ratelimit.py` - per-client token bucket keyed by a hash of the bearer token.
- `breaker.py` - closed / open / half-open; after the failure threshold the
  gateway answers 503 with `Retry-After` instead of queueing against a dead
  upstream.
- `upstream.py` - retries 408/409/425/429/5xx with exponential backoff and
  jitter, honours `Retry-After`, and stops when either the attempt cap or the
  retry time budget is reached.
- `app.py` - the request path. Identical in-flight requests share one upstream
  call (single-flight), the semaphore sheds load with 503 when the concurrency
  cap is reached, and shutdown drains in-flight requests before closing the
  client.
- `shared.py` - the cache and the circuit breaker in a SQLite file, so two
  gateway processes on one host share one cache and one view of provider health.
  Same interface as the in-memory versions; set `GATEWAY_SHARED_DB` to switch.
- `metrics.py` - counters plus p50/p95/p99 over a bounded latency window and a
  separate time-to-first-byte histogram for streams, exposed at `GET /metrics`.

### Streaming

A `stream: true` request is proxied chunk by chunk as server-sent events: the
gateway holds the upstream connection open and forwards bytes as they arrive,
so the client sees the first token after the provider's own latency plus about
two milliseconds. A non-200 upstream answer on a stream is read in full and
returned as that status. There are no retries on a stream: once the first byte
reached the client, a retry would duplicate output the caller already saw. If
the client disconnects, the generator is cancelled and the upstream response is
closed with it, which is what stops abandoned chat streams from billing; the
`stream_cancelled` counter records it.

## Run it

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -e ".[dev]"

# terminal 1: a stand-in provider (20 ms latency, optional scripted 429 storm)
FAKE_LATENCY_MS=20 uvicorn scripts.fake_upstream:app --port 9001

# terminal 2: the gateway
GATEWAY_UPSTREAM_URL=http://127.0.0.1:9001/v1/chat/completions \
  uvicorn nile_gateway.app:app_factory --factory --port 8080

curl -s localhost:8080/v1/chat/completions \
  -H 'authorization: Bearer any-local-token' -H 'content-type: application/json' \
  -d '{"model":"fake-small","messages":[{"role":"user","content":"hello"}]}'
curl -s localhost:8080/metrics | python3 -m json.tool
```

## Reproduce the numbers

```bash
make test      # 29 tests
make bench     # direct vs gateway latency, writes evidence/overhead.json
make storm     # 429 storm, fails if any request is lost, writes evidence/storm.json
make load      # concurrency sweep + cache phases, writes evidence/load.json
make stream    # streaming TTFB, chunk integrity and cancellation, evidence/stream.json
make shared    # two replicas with and without a shared cache, evidence/shared.json
```

Each script starts its own fake provider and gateway on free ports, waits for
both to answer, measures, and shuts them down. Nothing leaves the machine.

## The failures list

Part of the deliverable. What this gateway does not do, and what it would cost:

1. **Shared state is one host, not many.** The cache and breaker can be shared
   across processes through a SQLite file (`GATEWAY_SHARED_DB`), which is enough
   for two or three replicas on one machine and measured here: 20 upstream calls
   became 10. It is not enough for a real deployment: SQLite is a single writer,
   the file has to be on a local filesystem, and a multi-host setup needs Redis
   or similar. The per-client token buckets and the single-flight table are still
   per-process, so rate limits multiply by the replica count and identical
   in-flight requests only coalesce within one replica.
2. **Retries can duplicate a generation.** A timeout after the provider has
   already billed a completion means the retry pays twice. Retries are safe for
   determinism only when the request is deterministic; for `temperature > 0` the
   gateway will retry and may produce two different completions for one request,
   of which the caller sees one. Fixing this properly needs an idempotency key
   that the provider honours, which not every provider does.
3. **Streaming cannot be retried or cached.** A stream that dies mid-flight
   reaches the client truncated, because a retry after the first byte would
   duplicate output. Streams are never cached, so a repeated prompt costs a full
   provider call each time. There is also no backpressure control: a slow client
   is served as fast as the provider emits, and the memory between them is
   whatever the socket buffer holds.
4. **No key validation.** The bearer token is hashed to pick a rate-limit bucket;
   the gateway never checks it against a key store, so any non-empty token is
   accepted and the upstream is the only thing that rejects bad keys. That is a
   deliberate scope cut, and it means the gateway is not an auth boundary.
5. **No cost accounting.** Token usage is passed through untouched. There is no
   per-client budget, no quota per model, no spend metric.
6. **Cache correctness is exact-match only.** One changed word is a miss. No
   semantic or prefix caching, no normalisation of whitespace or role order.
7. **The storm is synthetic.** 80 scripted 429s from a local fake provider is not
   a real provider incident: real storms arrive with `Retry-After` in seconds,
   sometimes with a hard quota that no retry can pass. The measured behaviour
   (retry, then reject with `Retry-After`) is the intended one, but the retry
   budget has not been tuned against a real provider's limits.
8. **No per-request tracing or PII handling.** The gateway records counters and
   latencies, not request bodies. There is no log redaction because there are no
   request logs, and no trace propagation, so a slow request cannot be followed
   across services.
9. **Load shedding is a semaphore, not a queue.** When the concurrency cap is
   reached the answer is an immediate 503, even if a 10 ms wait would have
   served it. That is the right default under overload and the wrong one for a
   bursty workload.

## Layout

```
src/nile_gateway/config.py     settings from the environment
src/nile_gateway/cache.py      TTL + LRU, deterministic requests only
src/nile_gateway/ratelimit.py  per-client token bucket
src/nile_gateway/breaker.py    circuit breaker
src/nile_gateway/upstream.py   provider call with backoff and budget
src/nile_gateway/app.py        request path, single-flight, shed, drain
src/nile_gateway/metrics.py    counters and percentiles
scripts/fake_upstream.py       stand-in provider with a scripted 429 storm
scripts/bench_overhead.py      direct vs gateway latency
scripts/storm_429.py           429 storm, asserts zero loss
scripts/load_test.py           concurrency sweep and cache phases
tests/                         29 unit and integration tests
evidence/                      the runs behind every number above
```

## Run it in one command

```bash
docker compose up --build        # gateway on :8080, local fake provider on :9001
curl -s localhost:8080/v1/chat/completions \
  -H 'authorization: Bearer local' -H 'content-type: application/json' \
  -d '{"model":"fake-small","messages":[{"role":"user","content":"hello"}]}'
curl -sN localhost:8080/v1/chat/completions \
  -H 'authorization: Bearer local' -H 'content-type: application/json' \
  -d '{"model":"fake-small","stream":true,"messages":[{"role":"user","content":"hello"}]}'
```

Against a real provider, set `GATEWAY_UPSTREAM_URL` (and `GATEWAY_UPSTREAM_KEY`
if the provider needs one) and run the same image.

## More than the README

- [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) - the request path, the state
  model, and the decisions that are easy to get wrong.
- `evidence/` - the run behind every number: `overhead.json`, `load.json`,
  `storm.json`, `stream.json`, `shared.json`, `coverage.json` (line coverage of
  `src/` is 88.3%, measured with `make coverage` using the standard library).
