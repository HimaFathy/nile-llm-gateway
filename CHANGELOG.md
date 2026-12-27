# Changelog

All notable changes to this project are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.2.0] - 2026-12-27

### Added
- Streaming passthrough: `stream: true` requests are proxied chunk by chunk as
  server-sent events, with cancellation that closes the upstream response when
  the client disconnects, and a time-to-first-byte histogram at `GET /metrics`.
- Shared cache and circuit breaker across replicas through a SQLite file
  (`GATEWAY_SHARED_DB`), measured at two replicas: 20 upstream calls for 100
  requests became 10.
- `scripts/bench_stream.py` and `scripts/bench_shared.py`, with evidence files.
- `Dockerfile`, `docker-compose.yml` (gateway plus the local fake provider),
  `docs/ARCHITECTURE.md`, `make coverage`, issue and pull request templates,
  `CONTRIBUTING.md`, `SECURITY.md`, `CODE_OF_CONDUCT.md`, `CITATION.cff`.

### Fixed
- Single-flight waiters used to receive a placeholder response instead of the
  leader's result; they now receive the real status, body and headers.

## [0.1.0] - 2026-12-27

### Added
- First release: cache, coalescing, retries with backoff and budget, circuit
  breaker, per-client rate limiting, load shedding, metrics, graceful drain, and
  the 429-storm harness that asserts no request is lost.
