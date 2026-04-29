"""
core/retry.py — Async exponential backoff retry decorator and helper.

Usage (decorator):
    from core.retry import retry_async

    @retry_async(max_attempts=3, base_delay=1.0, max_delay=30.0, exceptions=(httpx.HTTPError,))
    async def call_external_api(...):
        ...

Usage (inline):
    result = await retry_call(my_fn, arg1, arg2, max_attempts=3)

After all retries are exhausted:
    - Raises RetryExhausted(original_exception, attempts)
    - Callers convert this to a degraded response string (never propagate raw to tools)
"""

from __future__ import annotations

import asyncio
import functools
import math
from typing import Any, Callable, Awaitable, Type, Tuple

from core.logger import get_logger

log = get_logger("retry")


class RetryExhausted(Exception):
    """Raised when all retry attempts are exhausted."""

    def __init__(self, cause: Exception, attempts: int) -> None:
        self.cause = cause
        self.attempts = attempts
        super().__init__(f"Retry exhausted after {attempts} attempt(s): {cause}")


def retry_async(
    *,
    max_attempts: int = 3,
    base_delay: float = 1.0,
    max_delay: float = 30.0,
    exceptions: Tuple[Type[Exception], ...] = (Exception,),
    label: str = "",
) -> Callable:
    """
    Decorator: retry an async function with exponential backoff.

    Backoff formula: min(base_delay * 2^(attempt-1), max_delay)
        attempt 1 → 1s, attempt 2 → 2s, attempt 3 → 4s, ...

    Only retries exceptions listed in *exceptions*.
    Raises RetryExhausted after all attempts fail.
    """
    def decorator(fn: Callable[..., Awaitable[Any]]) -> Callable[..., Awaitable[Any]]:
        fn_label = label or fn.__qualname__

        @functools.wraps(fn)
        async def wrapper(*args: Any, **kwargs: Any) -> Any:
            last_exc: Exception | None = None
            for attempt in range(1, max_attempts + 1):
                try:
                    return await fn(*args, **kwargs)
                except exceptions as exc:
                    last_exc = exc
                    if attempt == max_attempts:
                        log.error(
                            "retry.exhausted",
                            fn=fn_label,
                            attempts=attempt,
                            error=str(exc),
                        )
                        raise RetryExhausted(exc, attempt)
                    delay = min(base_delay * math.pow(2, attempt - 1), max_delay)
                    log.warning(
                        "retry.attempt_failed",
                        fn=fn_label,
                        attempt=attempt,
                        max_attempts=max_attempts,
                        backoff_seconds=round(delay, 1),
                        error=str(exc),
                    )
                    await asyncio.sleep(delay)
            raise RetryExhausted(last_exc, max_attempts)

        return wrapper
    return decorator


async def retry_call(
    fn: Callable[..., Awaitable[Any]],
    *args: Any,
    max_attempts: int = 3,
    base_delay: float = 1.0,
    max_delay: float = 30.0,
    exceptions: Tuple[Type[Exception], ...] = (Exception,),
    label: str = "",
    **kwargs: Any,
) -> Any:
    """
    Inline retry helper (no decorator needed).

    await retry_call(my_fn, arg1, kwarg=val, max_attempts=3)
    """
    wrapped = retry_async(
        max_attempts=max_attempts,
        base_delay=base_delay,
        max_delay=max_delay,
        exceptions=exceptions,
        label=label or getattr(fn, "__qualname__", str(fn)),
    )(fn)
    return await wrapped(*args, **kwargs)
