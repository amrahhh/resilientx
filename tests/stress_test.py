import asyncio
import random
import time
from resilientx import resilient
from resilientx.core.exceptions import MaxRetriesExceededError, CircuitBreakerOpenError
from resilientx.client.registry import global_registry

# Setup Redis
global_registry.setup_redis("redis://localhost:6379/0")

# Clean slate
global_registry.redis.flushall()

@resilient(
    service="stress_test_service",
    retries=1, # 1 attempt, 0 retries
    circuit_breaker=True,
    failure_threshold=3,
    recovery_timeout=30.0
)
async def flaky_api_call(request_id):
    # Simulate network delay
    await asyncio.sleep(0.01)
    
    if random.random() < 0.7:
        raise ConnectionError(f"Request {request_id} Failed!")
    return f"Request {request_id} Succeeded"

async def wrapped_call(request_id):
    # Stagger requests
    await asyncio.sleep(request_id * 0.01)
    try:
        res = await flaky_api_call(request_id)
        return res
    except CircuitBreakerOpenError as e:
        return e
    except MaxRetriesExceededError as e:
        return e

async def run_stress_test():
    print("🚀 Starting Stress Test: 100 Incremental Requests, 50% Failure Rate")
    
    tasks = [wrapped_call(i) for i in range(100)]
    
    results = await asyncio.gather(*tasks)
    
    successes = sum(1 for r in results if isinstance(r, str))
    failures = sum(1 for r in results if isinstance(r, MaxRetriesExceededError))
    cb_tripped = sum(1 for r in results if isinstance(r, CircuitBreakerOpenError))
    
    print("\n📊 Stress Test Results:")
    print(f"Total Requests: 100")
    print(f"Successes: {successes}")
    print(f"Real Failures (Allowed through): {failures}")
    print(f"Blocked by Circuit Breaker (Fast Fail): {cb_tripped}")
    
    state = global_registry.state_provider.get_state("stress_test_service")
    print(f"Final Circuit State: {state.upper()}")

    assert state in ["open", "half_open"], f"State should have tripped due to failure rate. Got: {state}"
    assert cb_tripped > 0, "Circuit breaker should have blocked subsequent requests."
    print("✅ Stress test passed! Shared circuit state effectively tripped for concurrent calls.")

if __name__ == "__main__":
    asyncio.run(run_stress_test())
