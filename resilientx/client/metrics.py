import logging

logger = logging.getLogger("resilientx")

try:
    from prometheus_client import Counter, Gauge
    METRICS_AVAILABLE = True
except ImportError:
    METRICS_AVAILABLE = False
    Counter = None
    Gauge = None

class MetricsHook:
    """Built-in hook that exports metrics to Prometheus."""
    
    def __init__(self):
        if not METRICS_AVAILABLE:
            logger.warning("resilientx initialized with metrics=True but prometheus_client is not installed.")
            self._enabled = False
            return
            
        self._enabled = True
        # Using registry names to avoid duplicate metric registration errors in some environments
        self.requests_total = Counter(
            'resilientx_requests_total', 
            'Total requests processed by resilientx', 
            ['service']
        )
        self.retries_total = Counter(
            'resilientx_retries_total', 
            'Total retries performed by resilientx', 
            ['service']
        )
        self.circuit_state = Gauge(
            'resilientx_circuit_state', 
            'Current state of the circuit breaker (0=closed, 1=open, 2=half_open)', 
            ['service']
        )

    def on_success(self, service: str, **kwargs):
        if self._enabled:
            self.requests_total.labels(service=service).inc()

    def on_retry(self, service: str, **kwargs):
        if self._enabled:
            self.retries_total.labels(service=service).inc()

    def on_failure(self, service: str, **kwargs):
        if self._enabled:
            self.requests_total.labels(service=service).inc()

    def set_circuit_state(self, service: str, state: str):
        if self._enabled:
            state_map = {"closed": 0, "open": 1, "half_open": 2}
            self.circuit_state.labels(service=service).set(state_map.get(state, 0))
