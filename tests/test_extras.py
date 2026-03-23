import pytest
import asyncio
import time
from typing import List

from resilientx import resilient
from resilientx.core.exceptions import RateLimitExceededError
from resilientx.client.alerting import BaseAlert
from resilientx.client.registry import global_registry

class MockAlertList(BaseAlert):
    def __init__(self):
        self.failures = []
        self.state_changes = []

    def on_failure(self, service: str, exception: Exception, **kwargs):
        self.failures.append((service, exception))

    def set_circuit_state(self, service: str, state: str):
        self.state_changes.append((service, state))

@pytest.mark.asyncio
async def test_alerting_hook():
    mock_alert = MockAlertList()
    
    @resilient(retries=1, exceptions=(ValueError,), alerts=[mock_alert], circuit_breaker=True, failure_threshold=2)
    async def failing_service():
        raise ValueError("Oops")

    with pytest.raises(Exception):
        await failing_service()
    
    assert len(mock_alert.failures) > 0
    assert mock_alert.failures[0][0] == "failing_service"
    assert isinstance(mock_alert.failures[0][1], ValueError)

@pytest.mark.asyncio
async def test_rate_limiting():
    # Reset registry for clean test
    global_registry.services.clear()
    
    @resilient(rate_limit=2, rate_limit_window=1)
    async def rate_limited_service():
        return "ok"

    # First two should succeed
    assert await rate_limited_service() == "ok"
    assert await rate_limited_service() == "ok"
    
    # Third should fail
    with pytest.raises(RateLimitExceededError):
        await rate_limited_service()
        
    # Wait for window to clear
    await asyncio.sleep(1.1)
    
    # Should succeed again
    assert await rate_limited_service() == "ok"

@pytest.mark.asyncio
async def test_dependencies_registration():
    @resilient(dependencies=["auth_svc", "db_svc"])
    async def main_service():
        return "ok"
        
    await main_service()
    
    entry = global_registry.get_service("main_service")
    assert entry is not None
    assert entry.config.get("dependencies") == ["auth_svc", "db_svc"]
