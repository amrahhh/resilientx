import pytest

from resilientx import MaxRetriesExceededError, resilient


@pytest.mark.asyncio
async def test_async_retry_success_first_try():
    calls = 0

    @resilient(retries=3, backoff=0.01)
    async def worker():
        nonlocal calls
        calls += 1
        return "success"

    result = await worker()
    assert result == "success"
    assert calls == 1


@pytest.mark.asyncio
async def test_async_retry_recovers():
    calls = 0

    @resilient(retries=3, backoff=0.01)
    async def worker():
        nonlocal calls
        calls += 1
        if calls < 3:
            raise ValueError("fail")
        return "success"

    result = await worker()
    assert result == "success"
    assert calls == 3


@pytest.mark.asyncio
async def test_async_retry_exceeds():
    calls = 0

    @resilient(retries=3, backoff=0.01)
    async def worker():
        nonlocal calls
        calls += 1
        raise ValueError("fail")

    with pytest.raises(MaxRetriesExceededError):
        await worker()
    assert calls == 3


def test_sync_retry_recovers():
    calls = 0

    @resilient(retries=3, backoff=0.01)
    def worker():
        nonlocal calls
        calls += 1
        if calls < 3:
            raise ValueError("fail")
        return "success"

    result = worker()
    assert result == "success"
    assert calls == 3
