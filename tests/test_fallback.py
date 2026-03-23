import pytest

from resilientx import resilient


def test_sync_fallback():
    def my_fallback():
        return "fallback_result"

    @resilient(retries=2, backoff=0.01, fallback=my_fallback)
    def worker():
        raise ValueError("fail")

    assert worker() == "fallback_result"


@pytest.mark.asyncio
async def test_async_fallback():
    async def my_fallback():
        return "fallback_result_async"

    @resilient(retries=2, backoff=0.01, fallback=my_fallback)
    async def worker():
        raise ValueError("fail")

    assert await worker() == "fallback_result_async"
