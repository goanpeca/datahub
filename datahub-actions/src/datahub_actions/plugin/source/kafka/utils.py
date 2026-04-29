import logging
import time
from typing import Any, Callable

logger = logging.getLogger(__name__)


def with_retry(
    max_attempts: int, max_backoff: float, func: Callable, *args: Any, **kwargs: Any
) -> Any:  # type: ignore
    curr_attempt = 0
    backoff = 0.3

    while curr_attempt < max_attempts:
        try:
            return func(*args, **kwargs)
        except Exception as e:
            logger.error(str(e))

            curr_attempt = curr_attempt + 1
            if curr_attempt >= max_attempts:
                # Re-raise the last exception so callers can distinguish
                # "operation returned None" from "operation failed permanently".
                # The single caller in kafka_event_source uses with_retry to
                # commit offsets; silent failures hid broken brokers from the
                # pipeline's failed_ack_count counter.
                logger.warning("kafka event source: exhausted all attempts.")
                raise

            backoff = backoff * 2
            if backoff > max_backoff:
                backoff = max_backoff
            time.sleep(backoff)
