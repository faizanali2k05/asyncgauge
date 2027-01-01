# Changelog

## 0.1.0 — Initial public release

- Original implementation (2026-10-14): concurrent sync/async probe execution,
  deadlines and structured results.
- Run synchronous checks in worker threads instead of blocking the event loop.
- Apply cooperative deadlines to both callable types, report timeouts
  separately, and propagate caller cancellation.
- Treat explicit False as an unhealthy check; omit raw exception text and offer
  value-free result serialization for public endpoints.
- Validate configuration before executing any checks and add an optional
  per-batch concurrency limit.
- Add regression tests, typed package metadata, CI and a manual PyPI Trusted
  Publishing workflow. Document thread and cancellation limitations.
