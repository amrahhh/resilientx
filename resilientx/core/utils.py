import logging

logger = logging.getLogger("resilientx")
logger.setLevel(logging.INFO)

# Default console handler
if not logger.handlers:
    handler = logging.StreamHandler()
    formatter = logging.Formatter('%(asctime)s - [%(name)s] - %(levelname)s - %(message)s')
    handler.setFormatter(formatter)
    logger.addHandler(handler)

def log_retry(attempt: int, delay: float, exception: Exception, func_name: str):
    """Log a retry attempt with consistent formatting."""
    logger.warning(
        f"Retry {attempt} for '{func_name}' in {delay:.2f}s due to: {type(exception).__name__}: {exception}"
    )

def log_circuit_state(state: str, func_name: str):
    """Log circuit breaker state transitions."""
    if state == "open":
        logger.error(f"🔴 Circuit OPEN for '{func_name}'")
    elif state == "half_open":
        logger.warning(f"🟡 Circuit HALF-OPEN for '{func_name}'")
    else:
        logger.info(f"🟢 Circuit CLOSED for '{func_name}'")
