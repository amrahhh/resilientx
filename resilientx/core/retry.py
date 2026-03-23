import random

from .config import DEFAULT_BACKOFF


def exponential_backoff_generator(base_delay=DEFAULT_BACKOFF, factor=2.0, max_delay=60.0):
    """Yields delay times using exponential backoff with full jitter."""
    attempt = 0
    while True:
        # Calculate exponential delay
        exp_delay = base_delay * (factor**attempt)
        # Cap at max_delay
        capped_delay = min(exp_delay, max_delay)
        # Full jitter: random amount between 0 and exponential delay
        jittered_delay = random.uniform(0, capped_delay)
        yield jittered_delay
        attempt += 1
