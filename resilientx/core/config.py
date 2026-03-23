import logging

# Default number of retries
DEFAULT_RETRIES = 3

# Default base delay for exponential backoff (in seconds)
DEFAULT_BACKOFF = 2.0

# Default exceptions to trigger a retry / circuit failure
DEFAULT_EXCEPTIONS = (Exception,)

# Default failures needed to open the circuit breaker
DEFAULT_FAILURE_THRESHOLD = 5

# Default recovery timeout (in seconds) before moving to HALF_OPEN
DEFAULT_RECOVERY_TIMEOUT = 30.0

# Logging level for resilientx operations
DEFAULT_LOG_LEVEL = logging.INFO
