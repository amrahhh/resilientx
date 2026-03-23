import asyncio
import logging

logger = logging.getLogger("resilientx.client")

class EventHook:
    """Hook that pushes events to the server for real-time dashboard updates."""
    
    def __init__(self):
        # We import here to avoid circular dependencies if the server isn't running
        try:
            from ..server.api import broadcast_event
            self.broadcast = broadcast_event
        except ImportError:
            self.broadcast = None

    def _safe_broadcast(self, event_type: str, service: str, details: str = ""):
        if self.broadcast:
            try:
                # Since hooks are called synchronously in the decorator, 
                # we need to schedule the async broadcast
                asyncio.create_task(self.broadcast(event_type, service, details))
            except Exception:
                pass

    def on_retry(self, service: str, attempt: int, delay: float, **kwargs):
        self._safe_broadcast("retry", service, f"Attempt {attempt+1} in {delay:.2f}s")

    def on_failure(self, service: str, **kwargs):
        self._safe_broadcast("failure", service, "Request failed")

    def on_success(self, service: str, **kwargs):
        self._safe_broadcast("success", service, "Request successful")

    def set_circuit_state(self, service: str, state: str):
        self._safe_broadcast("circuit_state_changed", service, f"State: {state}")
