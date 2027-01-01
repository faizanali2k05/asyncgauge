import asyncio
import json
import threading
from math import inf, nan

import pytest

from asyncgauge import healthy, run_all, run_probe


def test_sorted_mixed_probes():
    async def async_check():
        return "ready"

    results = asyncio.run(run_all({"z": async_check, "a": lambda: None}))
    assert [r.name for r in results] == ["a", "z"]
    assert healthy(results)
    assert results[1].value == "ready"


def test_failure_and_safe_public_output():
    def failing():
        raise RuntimeError("secret-password")

    results = asyncio.run(run_all({"bad": failing, "false": lambda: False, "good": lambda: 0}))
    assert not healthy(results)
    assert results[0].error == "RuntimeError"
    assert results[1].error == "probe returned False"
    assert results[2].ok
    assert "secret-password" not in json.dumps([r.as_dict(include_value=False) for r in results])
    assert "value" not in results[2].as_dict(include_value=False)


def test_value_opt_out():
    result = asyncio.run(run_probe("secret", lambda: object()))
    assert result.ok
    assert "value" in result.as_dict()
    json.dumps(result.as_dict(include_value=False))


def test_sync_does_not_block_async():
    async def check():
        release = threading.Event()

        def sync():
            return release.wait(timeout=1)

        async def unblock():
            release.set()
            return True

        results = await run_all({"a": sync, "b": unblock}, timeout=0.5)
        assert healthy(results)

    asyncio.run(check())


def test_sync_deadline_returns_before_worker_released():
    async def check():
        release = threading.Event()
        started = threading.Event()

        def sync():
            started.set()
            release.wait(timeout=2)
            return True

        try:
            result = await run_probe("slow", sync, timeout=0.05)
            assert started.is_set()
            assert not release.is_set()
            assert result.timed_out
            assert result.status == "timeout"
            assert not result.ok
        finally:
            release.set()

    asyncio.run(check())


def test_async_deadline():
    async def slow():
        await asyncio.sleep(10)

    result = asyncio.run(run_probe("slow", slow, timeout=0.01))
    assert result.timed_out and not result.ok


def test_async_user_timeout_is_not_deadline():
    async def failing():
        raise TimeoutError("private")

    result = asyncio.run(run_probe("failing", failing))
    assert not result.timed_out
    assert result.error == "TimeoutError"


def test_async_suppresses_deadline():
    async def slow():
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            return True

    result = asyncio.run(run_probe("slow", slow, timeout=0.01))
    assert not result.ok and result.timed_out


def test_async_callable_object():
    class Check:
        async def __call__(self):
            return "ready"

    result = asyncio.run(run_probe("callable", Check()))
    assert result.ok and result.value == "ready"


def test_coroutine_returning_wrapper():
    async def async_check():
        return 7

    def wrapper():
        return async_check()

    result = asyncio.run(run_probe("wrapped", wrapper))
    assert result.ok and result.value == 7


def test_late_coroutine_is_closed():
    async def check():
        release = threading.Event()
        finished = threading.Event()
        created = []

        async def inner():
            return True

        def wrapper():
            release.wait(timeout=2)
            coro = inner()
            created.append(coro)
            finished.set()
            return coro

        try:
            result = await run_probe("wrapped", wrapper, timeout=0.03)
            assert result.timed_out
        finally:
            release.set()
        assert await asyncio.to_thread(finished.wait, 1)
        for _ in range(100):
            if created[0].cr_frame is None:
                break
            await asyncio.sleep(0.001)
        assert created[0].cr_frame is None

    asyncio.run(check())


def test_caller_cancellation_propagates_and_cleans_up():
    async def check():
        started = asyncio.Event()
        cleaned = asyncio.Event()

        async def probe():
            started.set()
            try:
                await asyncio.sleep(10)
            finally:
                cleaned.set()

        task = asyncio.create_task(run_all({"a": probe}))
        await started.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert cleaned.is_set()

    asyncio.run(check())


def test_concurrency_limit_and_queue_time():
    async def check():
        active = 0
        peak = 0

        async def probe():
            nonlocal active, peak
            active += 1
            peak = max(peak, active)
            await asyncio.sleep(0.015)
            active -= 1
            return True

        results = await run_all({str(i): probe for i in range(8)}, timeout=0.3, max_concurrency=2)
        assert peak == 2
        assert healthy(results)

    asyncio.run(check())


@pytest.mark.parametrize("timeout", [0, -1, nan, inf, -inf])
def test_invalid_timeouts(timeout):
    with pytest.raises(ValueError):
        asyncio.run(run_probe("a", lambda: True, timeout))
    with pytest.raises(ValueError):
        asyncio.run(run_all({}, timeout))


@pytest.mark.parametrize("concurrency", [0, -1, 1.5, True, inf])
def test_invalid_concurrency(concurrency):
    with pytest.raises(ValueError):
        asyncio.run(run_all({}, max_concurrency=concurrency))


@pytest.mark.parametrize("name", ["", " ", None, 1])
def test_invalid_name(name):
    with pytest.raises(ValueError):
        asyncio.run(run_probe(name, lambda: True))


def test_invalid_batch_prevents_side_effects():
    called = False

    def probe():
        nonlocal called
        called = True

    with pytest.raises(TypeError):
        asyncio.run(run_all({"good": probe, "bad": None}))
    assert not called


def test_elapsed_and_empty():
    result = asyncio.run(run_probe("ok", lambda: True))
    assert result.elapsed >= 0
    assert healthy(asyncio.run(run_all({})))
