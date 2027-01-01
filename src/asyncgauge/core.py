from __future__ import annotations

import asyncio
import inspect
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from math import isfinite
from threading import Lock
from time import monotonic
from typing import Any

Probe = Callable[[], object]


@dataclass(frozen=True)
class ProbeResult:
    name: str
    ok: bool
    elapsed: float
    error: str | None = None
    value: Any = None
    timed_out: bool = False

    @property
    def status(self) -> str:
        if self.timed_out:
            return "timeout"
        return "ok" if self.ok else "error"

    def as_dict(self, *, include_value: bool = True) -> dict[str, Any]:
        result = {
            "name": self.name,
            "ok": self.ok,
            "status": self.status,
            "elapsed": self.elapsed,
            "error": self.error,
        }
        if include_value:
            result["value"] = self.value
        return result


def _validate(name: str, probe: Probe) -> None:
    if not isinstance(name, str) or not name.strip():
        raise ValueError("probe name must not be empty")
    if not callable(probe):
        raise TypeError("probe must be callable")


def _timeout(timeout: float) -> float:
    timeout = float(timeout)
    if not isfinite(timeout) or timeout <= 0:
        raise ValueError("timeout must be positive and finite")
    return timeout


async def _invoke(probe: Probe) -> object:
    if inspect.iscoroutinefunction(probe) or inspect.iscoroutinefunction(type(probe).__call__):
        value = probe()
    else:
        # A synchronous call cannot block the event loop. If a decorated
        # callable returns a coroutine after cancellation, close that unused
        # coroutine rather than leaving an unawaited coroutine behind.
        lock = Lock()
        abandoned = False
        pending: object = None

        def call() -> object:
            nonlocal pending
            result = probe()
            with lock:
                if abandoned:
                    if inspect.iscoroutine(result):
                        result.close()
                else:
                    pending = result
            return result

        try:
            value = await asyncio.to_thread(call)
        except asyncio.CancelledError:
            with lock:
                abandoned = True
                if inspect.iscoroutine(pending):
                    pending.close()
            raise
    if inspect.isawaitable(value):
        return await value
    return value


async def run_probe(name: str, probe: Probe, timeout: float = 5.0) -> ProbeResult:
    """Run a probe with a cooperative deadline; let caller cancellation propagate."""
    _validate(name, probe)
    timeout = _timeout(timeout)
    started = monotonic()
    deadline = asyncio.timeout(timeout)
    try:
        async with deadline:
            result = await _invoke(probe)
    except Exception as exc:
        elapsed = monotonic() - started
        if deadline.expired():
            return ProbeResult(name, False, elapsed, error="deadline exceeded", timed_out=True)
        # Never include exception messages: they may contain credentials.
        return ProbeResult(name, False, elapsed, error=type(exc).__name__)
    elapsed = monotonic() - started
    # Detect a probe that suppressed deadline cancellation or blocked the loop.
    if deadline.expired() or elapsed >= timeout:
        return ProbeResult(name, False, elapsed, error="deadline exceeded", timed_out=True)
    if result is False:
        return ProbeResult(name, False, elapsed, error="probe returned False", value=False)
    return ProbeResult(name, True, elapsed, value=result)


async def run_all(
    probes: Mapping[str, Probe],
    timeout: float = 5.0,
    *,
    max_concurrency: int | None = None,
) -> list[ProbeResult]:
    """Run independent probes concurrently with per-probe timeouts.

    Queue time is excluded from each deadline. The optional limit bounds
    active awaiting probes, not worker threads surviving a timeout.
    """
    timeout = _timeout(timeout)
    if max_concurrency is not None and (
        isinstance(max_concurrency, bool)
        or not isinstance(max_concurrency, int)
        or max_concurrency <= 0
    ):
        raise ValueError("max_concurrency must be a positive integer")
    items = list(probes.items())
    for name, probe in items:
        _validate(name, probe)
    if not items:
        return []
    semaphore = asyncio.Semaphore(max_concurrency or len(items))

    async def run(name: str, probe: Probe) -> ProbeResult:
        async with semaphore:
            return await run_probe(name, probe, timeout)

    results = await asyncio.gather(*(run(name, probe) for name, probe in items))
    return sorted(results, key=lambda result: result.name)


def healthy(results: Sequence[ProbeResult]) -> bool:
    """Return whether every probe succeeded (an empty result set is healthy)."""
    return all(result.ok for result in results)
