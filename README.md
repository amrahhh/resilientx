# ResilientX

A smart retry system and circuit breaker library for external API calls, built with an **async-first** mindset.

## Two Tiers of Resilience

### 🌍 Open-Source (Free)
The core library is entirely free and open-source.
- **Dead simple API**: One single `@resilient` decorator for both sync and async.
- **Circuit Breaker**: `CLOSED`, `HALF_OPEN`, `OPEN` state machine with thread-safe locks.
- **Exponential Backoff**: Built-in full jitter to prevent thundering herds.
- **Fallbacks**: Provide a fallback function gracefully executing when everything fails.

### 🚀 ResilientX SaaS (Premium)
Unlock the full potential of your resilient architecture with our hosted enterprise features.
- **Real-time Dashboard**: A high-performance control plane with live event streaming and timeline feeds.
- **Analytics & Dependency Maps**: Auto-generated visualizations of your service interactions and deep metrics (success rates, latencies).
- **Advanced Alerting**: Native webhook integration for Slack, Telegram, and Email.
- **Rate Limiting**: Distributed, high-performance token bucket rate limiting synced with your circuit breakers.
- **Master Kill Switch**: Instantly disable any service seamlessly from the UI to block incoming requests.

## Installation
```bash
# Core free library
pip install resilientx

# For SaaS integrations (Dashboard, Analytics, Alerting):
pip install "resilientx[saas]"
```

## Quickstart

### Basic Retry

```python
import asyncio
from resilientx import resilient

@resilient(retries=3, backoff=2, exceptions=(TimeoutError, ConnectionError))
async def fetch_data():
    # your flaky API call
    return {"status": "ok"}

asyncio.run(fetch_data())
```

### Circuit Breaker & Fallback
Protect your system from cascading failures using a circuit breaker and fallback method.

```python
async def get_cached_user():
    return {"user": "cached", "id": 0}

@resilient(
    retries=2,
    circuit_breaker=True,
    failure_threshold=5,
    recovery_timeout=30.0,
    fallback=get_cached_user
)
async def get_user_from_db():
    raise ConnectionError("Database is down!")

# Returns {"user": "cached", "id": 0} after 2 retries
# Subsequent calls trip the circuit instantly without waiting for retries!
```

### Metrics & Hooks
`resilientx` natively supports Prometheus metrics and custom execution hooks to integrate cleanly with any observability stack.

```python
from resilientx import resilient

class MyCustomHook:
    def on_success(self, func_name):
        print(f"{func_name} succeeded!")
        
    def on_retry(self, func_name, attempt, delay, exception):
        print(f"{func_name} failed. Retrying in {delay}s...")

@resilient(retries=3, metrics=True, hooks=[MyCustomHook()])
def test_call():
    pass
```

## ResilientX SaaS Features

### 🔗 Service-level Shared State
Group multiple functions under a single service name to share circuit breaker state and configuration.

```python
@resilient(service="payment_gateway", circuit_breaker=True)
async def stripe_pay():
    ...

@resilient(service="payment_gateway") # Shares state with stripe_pay
async def paypal_pay():
    ...
```

### ⚡ Real-time Control Plane (WebSockets)
A high-performance dashboard with live event streaming, timeline feed, and advanced metrics.

```bash
pip install "resilientx[dashboard]"
```

```python
from resilientx.server import start_dashboard
start_dashboard(port=8000)
```

## Advanced SaaS Integrations

### 🔔 Alerting (Slack, Telegram, Email)
Trigger real-time webhooks on circuit state changes and request failures.

```python
from resilientx.client.alerting import SlackAlert, TelegramAlert

slack = SlackAlert(webhook_url="https://hooks.slack.com/...")
telegram = TelegramAlert(bot_token="12345:ABC", chat_id="-100123")

@resilient(alerts=[slack, telegram])
async def my_critical_service():
    ...
```

### ⏱️ Rate Limiting
Apply a high-performance Rate Limiting policy that integrates gracefully alongside the Circuit Breaker logic, natively supporting Redis.

```python
# Allow 100 requests every 60 seconds
@resilient(rate_limit=100, rate_limit_window=60)
async def high_throughput_api():
    ...
```

### 🗺️ Service Dependency Map
Automatically track service dependencies and visualize them in the SaaS Dashboard control plane out-of-the-box.

```python
@resilient(dependencies=["payment_gateway", "auth_service"])
async def checkout_service():
    ...
```

## Configuration Reference
You can pass these overrides directly into `@resilient`:
- `service`: Unique identifier for the service (default: function name)
- `retries`: Max number of retry attempts (default: 3)
- `backoff`: Base delay for exponential backoff in seconds (default: 2.0)
- `exceptions`: Tuple of exceptions to intercept (default: `(Exception,)`)
- `circuit_breaker`: Enable circuit breaker state machine (default: `False`)
- `failure_threshold`: Consecutive failures before triggering `OPEN` state (default: 5)
- `recovery_timeout`: Seconds to wait in `OPEN` state before switching to `HALF_OPEN` (default: 30.0)
- `fallback`: Optional callable executing when max retries hit or circuit is `OPEN` (default: `None`)
- `metrics`: Enable native Prometheus metric exportation (default: `False`)
- `telemetry`: Enable native OpenTelemetry tracing (default: `False`)
- `hooks`: List of intercepting hook instances (default: `None`)
- `alerts`: List of alerting webhook instances (e.g. `SlackAlert`) (default: `None`)
- `rate_limit`: Max requests allowed per window (default: `None`)
- `rate_limit_window`: Window size in seconds for rate limit (default: `60`)
- `dependencies`: List of downstream service dependencies (default: `None`)