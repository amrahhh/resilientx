import threading
import time
from enum import Enum

from .config import DEFAULT_FAILURE_THRESHOLD, DEFAULT_RECOVERY_TIMEOUT
from .exceptions import CircuitBreakerOpenError
from .utils import log_circuit_state
from .state import StateProvider, InMemoryStateProvider


class CircuitState(Enum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


class CircuitBreaker:
    def __init__(
        self,
        failure_threshold=DEFAULT_FAILURE_THRESHOLD,
        recovery_timeout=DEFAULT_RECOVERY_TIMEOUT,
        state_provider: StateProvider = None
    ):
        self.failure_threshold = failure_threshold
        self.recovery_timeout = recovery_timeout
        self.state_provider = state_provider or InMemoryStateProvider()
        
        # Lock for local thread-safe state transitions if memory is used,
        # but the provider should ideally handle its own atomicity.

        # Lock for thread-safe state transitions
        self._lock = threading.Lock()

    def _open_circuit(self, func_name="unknown"):
        """Internal method to open the circuit."""
        self.state_provider.set_state(func_name, CircuitState.OPEN.value)
        self.state_provider.set_last_failure_time(func_name, time.time())
        log_circuit_state(CircuitState.OPEN.value, func_name)

    def _half_open_circuit(self, func_name="unknown"):
        """Internal method to half-open the circuit."""
        self.state_provider.set_state(func_name, CircuitState.HALF_OPEN.value)
        log_circuit_state(CircuitState.HALF_OPEN.value, func_name)

    def _close_circuit(self, func_name="unknown"):
        """Internal method to close the circuit."""
        self.state_provider.set_state(func_name, CircuitState.CLOSED.value)
        self.state_provider.reset_failure(func_name)
        log_circuit_state(CircuitState.CLOSED.value, func_name)

    @property
    def state(self):
        # We need a way to check state in decorator
        return self.get_state("unknown")

    def get_state(self, func_name="unknown") -> CircuitState:
        return CircuitState(self.state_provider.get_state(func_name))

    def before_request(self, func_name="unknown"):
        """Called before a request is made. Raises CircuitBreakerOpenError if open."""
        with self._lock:
            current_state = self.get_state(func_name)
            if current_state == CircuitState.OPEN:
                last_failure_time = self.state_provider.get_last_failure_time(func_name)
                if last_failure_time and time.time() - last_failure_time >= self.recovery_timeout:
                    # Time has passed, transition to half-open to test the external service
                    self._half_open_circuit(func_name)
                else:
                    # Circuit is still open, fail fast
                    raise CircuitBreakerOpenError("Circuit is OPEN")

    def on_success(self, func_name="unknown"):
        """Called when a request succeeds."""
        with self._lock:
            current_state = self.get_state(func_name)
            failure_count = self.state_provider.get_failure_count(func_name)
            if current_state == CircuitState.HALF_OPEN or failure_count > 0:
                self._close_circuit(func_name)

    def on_failure(self, func_name="unknown"):
        """Called when a request fails."""
        with self._lock:
            failure_count = self.state_provider.increment_failure(func_name)
            current_state = self.get_state(func_name)
            if current_state == CircuitState.HALF_OPEN or failure_count >= self.failure_threshold:
                self._open_circuit(func_name)
