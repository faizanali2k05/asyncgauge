# AsyncGauge

Lightweight concurrent health and readiness checks for Python services.
Run synchronous and asynchronous probes together, apply per-probe deadlines,
and collect structured results without a web framework. Python 3.11+, MIT,
no runtime dependencies.

## Install

```bash
python -m pip install asyncgauge
```

## Quick start

```python
import asyncio
from asyncgauge import healthy, run_all

async def check_database():
    # Replace with an async database connectivity check.
    return True

def check_queue():
    # Replace with a bounded synchronous queue connectivity check.
    return True

async def main():
    results = await run_all(
        {"database": check_database, "queue": check_queue},
        timeout=2.0,
        max_concurrency=4,
    )
    print({
        "status": "ready" if healthy(results) else "degraded",
        "checks": [item.as_dict(include_value=False) for item in results],
    })

asyncio.run(main())
```

Use the same API within a FastAPI, Flask (async view), or other async service.
The application decides what HTTP status to return. Probes are trusted
callables and may perform arbitrary work; do not execute untrusted code.

## Result semantics

- Returning explicit `False` marks the probe unhealthy. Other successfully
  returned values, including `None` and zero, are treated as success.
- Exceptions produce an error result with the exception type, not the raw
  message. The library does not serialize tracebacks or exception messages.
- A deadline failure produces `status="timeout"` and `timed_out=True`.
- Results are sorted by name; elapsed time is measured in seconds.
- `healthy(results)` is true if all results succeeded, including an empty set.
  Validate required checks at the application level.

Use `run_probe(name, callable, timeout=5.0)` for a single check, and
`run_all(mapping, timeout=5.0, max_concurrency=None)` for a group.
By default all probes may be scheduled concurrently. An optional positive
integer caps actively awaited probes within that batch; per-probe timeouts
start when a slot is acquired (queue time is excluded).

`ProbeResult.as_dict()` preserves the raw return value for internal use.
For public endpoints use `include_value=False`: raw values may contain
secrets or non-JSON-serializable objects. Probe names and exception class
names remain visible, so choose safe names.

## Deadline and cancellation limitations

Synchronous callables run in the event loop's default thread executor.
A timed-out synchronous function **cannot be forcibly stopped** by asyncio
and may continue running after its result is reported. The concurrency cap
does not count those surviving threads; provide driver-level network
timeouts and keep checks bounded, read-only and thread-safe. Do not use
this as a hard execution sandbox. Async callables must cooperate with
cancellation and must not block the event loop. Explicit caller cancellation
propagates instead of being reported as an ordinary probe error.

Deadlines are per probe, not a total batch wall-clock guarantee. In particular
`asyncio.run()` may wait for executor shutdown after the coroutine returns.
A synchronous callable must not require the event-loop thread. Prefer async
functions for loop-bound clients and synchronous functions for thread-safe
clients. AsyncGauge does not provide scheduling, metrics export, dependency
discovery or distributed service orchestration.

## Development

```bash
python -m pip install -e ".[dev]"
python -m pytest -q
ruff check src tests
ruff format --check src tests
mypy src
```

See [CHANGELOG.md](CHANGELOG.md) and the [issue tracker](https://github.com/faizanali2k05/asyncgauge/issues).
