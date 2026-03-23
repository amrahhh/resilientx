import asyncio

import pytest

from resilientx import CircuitBreakerOpenError, resilient


@pytest.mark.asyncio
async def test_circuit_breaker_trips_and_recovers():
    calls = 0

    @resilient(retries=1, circuit_breaker=True, failure_threshold=2, recovery_timeout=0.1)
    async def worker(fail=True):
        nonlocal calls
        calls += 1
        if fail:
            raise ValueError("fail")
        return "success"

    # First call fails
    with pytest.raises(Exception):
        await worker(fail=True)

    # Second call fails AND trips breaker
    with pytest.raises(CircuitBreakerOpenError):
        await worker(fail=True)

    # Third call fails fast (Circuit is OPEN)
    with pytest.raises(CircuitBreakerOpenError):
        await worker(fail=True)

    # Wait for recovery
    await asyncio.sleep(0.15)

    # Fourth call recovers (HALF_OPEN -> CLOSED)
    res = await worker(fail=False)
    assert res == "success"


def test_sync_circuit_breaker_trips():
    calls = 0

    @resilient(retries=1, circuit_breaker=True, failure_threshold=1, recovery_timeout=0.1)
    def worker(fail=True):
        nonlocal calls
        calls += 1
        if fail:
            raise ValueError("fail")
        return "success"

    # First call fails and trips breaker (threshold=1)
    with pytest.raises(CircuitBreakerOpenError):
        worker(fail=True)

    # Second call fails fast
    with pytest.raises(CircuitBreakerOpenError):
        worker(fail=True)
