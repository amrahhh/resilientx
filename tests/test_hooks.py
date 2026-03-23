import pytest

from resilientx import MaxRetriesExceededError, resilient


class MockHook:
    def __init__(self):
        self.success_calls = []
        self.failure_calls = []
        self.retry_calls = []
        self.circuit_state_calls = []

    def on_success(self, func_name):
        self.success_calls.append(func_name)

    def on_failure(self, func_name, exception):
        self.failure_calls.append((func_name, exception))

    def on_retry(self, func_name, attempt, delay, exception):
        self.retry_calls.append((func_name, attempt))

    def set_circuit_state(self, func_name, state):
        self.circuit_state_calls.append((func_name, state))


@pytest.mark.asyncio
async def test_hooks_success_and_retry():
    hook = MockHook()
    calls = 0

    @resilient(retries=2, backoff=0.01, hooks=[hook])
    async def worker():
        nonlocal calls
        calls += 1
        if calls < 2:
            raise ValueError("fail")
        return "success"

    res = await worker()
    assert res == "success"

    assert len(hook.success_calls) == 1
    assert len(hook.retry_calls) == 1
    assert hook.retry_calls[0][0] == "worker"
    assert hook.retry_calls[0][1] == 1
    assert len(hook.failure_calls) == 0


def test_hooks_failure():
    hook = MockHook()

    @resilient(retries=2, backoff=0.01, hooks=[hook])
    def worker():
        raise ValueError("fail")

    with pytest.raises(MaxRetriesExceededError):
        worker()

    assert len(hook.success_calls) == 0
    assert len(hook.retry_calls) == 1
    assert len(hook.failure_calls) == 1
    assert hook.failure_calls[0][0] == "worker"
