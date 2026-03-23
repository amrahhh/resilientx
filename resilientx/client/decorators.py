import asyncio
import functools
import time
from typing import Any, Callable, Optional, Tuple, Type, Union

from ..core import (
    CircuitBreaker,
    CircuitBreakerOpenError,
    CircuitState,
    MaxRetriesExceededError,
    RateLimitExceededError,
    exponential_backoff_generator,
)
from ..core.config import (
    DEFAULT_BACKOFF,
    DEFAULT_EXCEPTIONS,
    DEFAULT_FAILURE_THRESHOLD,
    DEFAULT_RECOVERY_TIMEOUT,
    DEFAULT_RETRIES,
)
from .event_hook import EventHook
from .metrics import MetricsHook
from .registry import global_registry
from .telemetry import TelecomHook
from ..core.utils import log_retry

def resilient(
    service: Optional[str] = None,
    retries: int = DEFAULT_RETRIES,
    backoff: float = DEFAULT_BACKOFF,
    exceptions: Tuple[Type[Exception], ...] = DEFAULT_EXCEPTIONS,
    circuit_breaker: bool = False,
    failure_threshold: int = DEFAULT_FAILURE_THRESHOLD,
    recovery_timeout: float = DEFAULT_RECOVERY_TIMEOUT,
    fallback: Optional[Any] = None,
    metrics: bool = False,
    telemetry: bool = False,
    hooks: Optional[list] = None,
    alerts: Optional[list] = None,
    rate_limit: Optional[int] = None,
    rate_limit_window: int = 60,
    dependencies: Optional[list] = None,
):
    """
    Decorator to add smart retry and circuit breaker capabilities.
    Supports service-level shared state and runtime configuration.
    """
    def decorator(func: Callable):
        is_coroutine = asyncio.iscoroutinefunction(func)
        func_name = func.__name__
        service_name = service or func_name # Fallback to function name if no service key provided

        # Initial config for registry
        initial_config = {
            "retries": retries,
            "backoff": backoff,
            "exceptions": exceptions,
            "circuit_breaker": circuit_breaker,
            "failure_threshold": failure_threshold,
            "recovery_timeout": recovery_timeout,
            "metrics": metrics,
            "telemetry": telemetry,
            "rate_limit": rate_limit,
            "rate_limit_window": rate_limit_window,
            "dependencies": dependencies,
        }

        # Get or create the shared service entry
        entry = global_registry.get_or_create_service(service_name, initial_config)

        # Create the circuit breaker instance for the service if not already present
        if circuit_breaker and not entry.cb:
            entry.cb = CircuitBreaker(failure_threshold, recovery_timeout, state_provider=global_registry.state_provider)

        _hooks = list(hooks or [])
        _hooks.append(EventHook())
        if metrics:
            _hooks.append(MetricsHook())
        if telemetry:
            _hooks.append(TelecomHook())
        if alerts:
            _hooks.extend(alerts)

        def _fire_hook(method_name, *args, **kwargs):
            for hook in _hooks:
                method = getattr(hook, method_name, None)
                if callable(method):
                    try:
                        return method(*args, **kwargs)
                    except Exception:
                        pass
            return None

        async def _execute_fallback_async(*args, **kwargs):
            if asyncio.iscoroutinefunction(fallback):
                return await fallback(*args, **kwargs)
            return fallback(*args, **kwargs)

        def _execute_fallback_sync(*args, **kwargs):
            if asyncio.iscoroutinefunction(fallback):
                raise RuntimeError("Cannot use an async fallback with a sync function.")
            return fallback(*args, **kwargs)

        @functools.wraps(func)
        async def async_wrapper(*args, **kwargs):
            # Fetch latest from registry (which checks Redis if configured)
            entry = global_registry.get_or_create_service(service_name, initial_config)
            
            if entry.is_disabled:
                raise RuntimeError(f"Service '{service_name}' is currently DISABLED via Kill Switch.")

            current_config = entry.config
            d_retries = current_config.get("retries", retries)
            d_backoff = current_config.get("backoff", backoff)
            d_exceptions = current_config.get("exceptions", exceptions)
            d_rate_limit = current_config.get("rate_limit", rate_limit)
            d_rate_limit_window = current_config.get("rate_limit_window", rate_limit_window)

            if d_rate_limit is not None:
                is_allowed = global_registry.state_provider.check_rate_limit(service_name, d_rate_limit, d_rate_limit_window)
                if not is_allowed:
                    entry.add_event("rate_limit_exceeded", f"Exceeded limit of {d_rate_limit} req/{d_rate_limit_window}s")
                    if fallback:
                        return await _execute_fallback_async(*args, **kwargs)
                    raise RateLimitExceededError(f"Rate limit exceeded for service '{service_name}'")

            span = _fire_hook("on_request", service_name)
            start_time = time.perf_counter()
            
            cb = entry.cb
            if cb:
                try:
                    cb.before_request(service_name)
                except CircuitBreakerOpenError as e:
                    entry.stats["circuit_state"] = cb.get_state(service_name).value
                    if fallback:
                        return await _execute_fallback_async(*args, **kwargs)
                    raise e

            backoff_gen = exponential_backoff_generator(base_delay=d_backoff)
            last_exception = None

            for attempt in range(d_retries):
                try:
                    result = await func(*args, **kwargs)
                    duration = time.perf_counter() - start_time
                    entry.record_call(duration, success=True)
                    
                    if cb:
                        cb.on_success(service_name)
                        current_state = cb.get_state(service_name).value
                        entry.stats["circuit_state"] = current_state
                        _fire_hook("set_circuit_state", service_name, current_state)

                    _fire_hook("on_success", service_name, span=span)
                    return result
                except d_exceptions as e:
                    last_exception = e
                    duration = time.perf_counter() - start_time
                    entry.record_call(duration, success=False)
                    
                    if cb:
                        cb.on_failure(service_name)
                        current_state = cb.get_state(service_name)
                        entry.stats["circuit_state"] = current_state.value
                        _fire_hook("set_circuit_state", service_name, current_state.value)
                        
                        if current_state == CircuitState.OPEN:
                            entry.add_event("circuit_tripped", f"Tripped after {attempt+1} retries")
                            _fire_hook("on_failure", service_name, last_exception, span=span)
                            if fallback:
                                return await _execute_fallback_async(*args, **kwargs)
                            raise CircuitBreakerOpenError("Circuit tripped securely.") from e

                    if attempt < d_retries - 1:
                        entry.stats["retries"] += 1
                        delay = next(backoff_gen)
                        entry.add_event("retry", f"Attempt {attempt+2} after {delay:.2f}s")
                        log_retry(attempt + 1, delay, e, service_name)
                        _fire_hook("on_retry", service_name, attempt + 1, delay, e, span=span)
                        await asyncio.sleep(delay)

            _fire_hook("on_failure", service_name, last_exception, span=span)
            if fallback:
                return await _execute_fallback_async(*args, **kwargs)

            raise MaxRetriesExceededError("Max retries exceeded", last_exception=last_exception) from last_exception

        @functools.wraps(func)
        def sync_wrapper(*args, **kwargs):
            # Fetch latest from registry
            entry = global_registry.get_or_create_service(service_name, initial_config)
            
            if entry.is_disabled:
                raise RuntimeError(f"Service '{service_name}' is currently DISABLED via Kill Switch.")

            current_config = entry.config
            d_retries = current_config.get("retries", retries)
            d_backoff = current_config.get("backoff", backoff)
            d_exceptions = current_config.get("exceptions", exceptions)
            d_rate_limit = current_config.get("rate_limit", rate_limit)
            d_rate_limit_window = current_config.get("rate_limit_window", rate_limit_window)

            if d_rate_limit is not None:
                is_allowed = global_registry.state_provider.check_rate_limit(service_name, d_rate_limit, d_rate_limit_window)
                if not is_allowed:
                    entry.add_event("rate_limit_exceeded", f"Exceeded limit of {d_rate_limit} req/{d_rate_limit_window}s")
                    if fallback:
                        return _execute_fallback_sync(*args, **kwargs)
                    raise RateLimitExceededError(f"Rate limit exceeded for service '{service_name}'")

            span = _fire_hook("on_request", service_name)
            start_time = time.perf_counter()
            
            cb = entry.cb
            if cb:
                try:
                    cb.before_request(service_name)
                except CircuitBreakerOpenError as e:
                    entry.stats["circuit_state"] = cb.get_state(service_name).value
                    if fallback:
                        return _execute_fallback_sync(*args, **kwargs)
                    raise e

            backoff_gen = exponential_backoff_generator(base_delay=d_backoff)
            last_exception = None

            for attempt in range(d_retries):
                try:
                    result = func(*args, **kwargs)
                    duration = time.perf_counter() - start_time
                    entry.record_call(duration, success=True)
                    
                    if cb:
                        cb.on_success(service_name)
                        current_state = cb.get_state(service_name).value
                        entry.stats["circuit_state"] = current_state
                        _fire_hook("set_circuit_state", service_name, current_state)

                    _fire_hook("on_success", service_name, span=span)
                    return result
                except d_exceptions as e:
                    last_exception = e
                    duration = time.perf_counter() - start_time
                    entry.record_call(duration, success=False)
                    
                    if cb:
                        cb.on_failure(service_name)
                        current_state = cb.get_state(service_name)
                        entry.stats["circuit_state"] = current_state.value
                        _fire_hook("set_circuit_state", service_name, current_state.value)
                        
                        if current_state == CircuitState.OPEN:
                            entry.add_event("circuit_tripped", f"Tripped after {attempt+1} retries")
                            _fire_hook("on_failure", service_name, last_exception, span=span)
                            if fallback:
                                return _execute_fallback_sync(*args, **kwargs)
                            raise CircuitBreakerOpenError("Circuit tripped securely.") from e

                    if attempt < d_retries - 1:
                        entry.stats["retries"] += 1
                        delay = next(backoff_gen)
                        entry.add_event("retry", f"Attempt {attempt+2} after {delay:.2f}s")
                        log_retry(attempt + 1, delay, e, service_name)
                        _fire_hook("on_retry", service_name, attempt + 1, delay, e, span=span)
                        time.sleep(delay)

            _fire_hook("on_failure", service_name, last_exception, span=span)
            if fallback:
                return _execute_fallback_sync(*args, **kwargs)

            raise MaxRetriesExceededError("Max retries exceeded", last_exception=last_exception) from last_exception

        return async_wrapper if is_coroutine else sync_wrapper

    return decorator
