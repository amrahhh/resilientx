class ResilientXError(Exception):
    """Base exception for all resilientx errors."""

    pass


class CircuitBreakerOpenError(ResilientXError):
    """Raised when an operation is attempted but the circuit breaker is OPEN."""

    pass


class MaxRetriesExceededError(ResilientXError):
    """Raised when the maximum number of retries is exceeded and no fallback is provided."""

    def __init__(self, message="Max retries exceeded", last_exception=None):
        super().__init__(message)
        self.last_exception = last_exception


class RateLimitExceededError(ResilientXError):
    """Raised when the rate limit window for a service is exceeded."""

    pass
