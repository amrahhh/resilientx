import logging
from typing import Any

logger = logging.getLogger("resilientx")

try:
    from opentelemetry import trace
    from opentelemetry.trace import Status, StatusCode
    OTEL_AVAILABLE = True
except ImportError:
    OTEL_AVAILABLE = False
    trace = None
    Status = None
    StatusCode = None

class TelecomHook:
    """Built-in telemetry hook that exports to OpenTelemetry."""
    
    def __init__(self, tracer_name="resilientx"):
        if not OTEL_AVAILABLE:
            logger.warning("resilientx initialized with telemetry but opentelemetry is not installed.")
            self._enabled = False
            return
            
        self._enabled = True
        self.tracer = trace.get_tracer(tracer_name)

    def on_request(self, service: str, span_name: str = None):
        """Starts a new span for the request."""
        if self._enabled:
            return self.tracer.start_as_current_span(span_name or f"resilientx.{service}")
        return None

    def on_success(self, service: str, span: Any = None):
        """Ends the span with a success status."""
        if self._enabled and span:
            span.set_status(Status(StatusCode.OK))
            span.end()

    def on_failure(self, service: str, exception: Exception, span: Any = None):
        """Ends the span with an error status."""
        if self._enabled and span:
            span.record_exception(exception)
            span.set_status(Status(StatusCode.ERROR, str(exception)))
            span.end()

    def on_retry(self, service: str, attempt: int, delay: float, exception: Exception, span: Any = None):
        """Logs a retry event within the current span."""
        if self._enabled and span:
            span.add_event("retry", attributes={
                "attempt": attempt,
                "delay": delay,
                "exception": str(exception)
            })
