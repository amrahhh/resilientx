import pytest

from resilientx import resilient

try:
    from prometheus_client import REGISTRY

    HAS_PROMETHEUS = True
except ImportError:
    HAS_PROMETHEUS = False


@pytest.mark.skipif(not HAS_PROMETHEUS, reason="prometheus_client not installed")
def test_metrics_integration():
    # Clear registry for accurate testing
    before = (
        REGISTRY.get_sample_value(
            "resilientx_requests_total",
            {"function": "metric_worker", "status": "success"},
        )
        or 0
    )

    @resilient(retries=1, metrics=True)
    def metric_worker():
        return "success"

    metric_worker()

    after = REGISTRY.get_sample_value("resilientx_requests_total", {"function": "metric_worker", "status": "success"})
    assert after == before + 1
