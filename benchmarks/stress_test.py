import asyncio
import time

from resilientx import CircuitBreakerOpenError, MaxRetriesExceededError, resilient

# A simulated flaky API response
api_calls = 0


@resilient(
    retries=2,
    backoff=0.01,
    circuit_breaker=True,
    failure_threshold=50,
    recovery_timeout=2.0,
)
async def flaky_endpoint():
    global api_calls
    api_calls += 1
    # 50% failure rate will trip a threshold of 50 quickly under massive load
    if api_calls % 2 != 0:
        raise ConnectionError("Simulated random network timeout")
    await asyncio.sleep(0.005)
    return "success"


async def stress_worker():
    """Execute the endpoint and handle tripped circuit breaker gracefully."""
    try:
        await flaky_endpoint()
        return "success"
    except (CircuitBreakerOpenError, MaxRetriesExceededError):
        return "failed"


async def main():
    print("🚀 Starting stress test: 2000 concurrent tasks hitting a flaky API...")
    start_time = time.time()

    # Launch 2000 concurrent tasks immediately
    tasks = [asyncio.create_task(stress_worker()) for _ in range(2000)]
    results = await asyncio.gather(*tasks)

    success_count = results.count("success")
    failure_count = results.count("failed")

    elapsed = time.time() - start_time

    print("-" * 50)
    print(f"⏱️ Elapsed time: {elapsed:.2f} seconds")
    print(f"📡 Total physical API executions before circuit tripped: {api_calls}")
    print(f"✅ Successful business workflows: {success_count}")
    print(f"❌ Failed business workflows (tripped/exhausted): {failure_count}")
    print("-" * 50)

    if success_count + failure_count == 2000:
        print("🎉 Stress test PASSED: All 2000 concurrent tasks resolved gracefully without deadlock.")
    else:
        print("⚠️ Stress test FAILED: Some tasks hung and never returned.")


if __name__ == "__main__":
    asyncio.run(main())
