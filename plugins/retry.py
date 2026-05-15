"""
RetryPolicy executor with exponential backoff.

Implements the retry algorithm from the design document:
- Execute task_fn up to (max_retries + 1) total attempts
- Exponential backoff: double delay each attempt, capped at max_retry_delay
- Non-retryable exceptions are re-raised immediately without consuming retry budget
- RetryExhausted raised with full attempt history when all retries exhausted
- Returns result immediately on first successful attempt

Requirements: 6.1, 6.2, 6.3, 6.4, 6.5, 6.6
"""
from __future__ import annotations

import logging
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, TypeVar

from plugins.models import RetryPolicy, RetryExhausted

logger = logging.getLogger(__name__)

T = TypeVar("T")


@dataclass
class AttemptError:
    """Record of a single failed attempt."""
    attempt: int
    exception: Exception
    timestamp: datetime
    delay_before_next: float  # seconds; 0 if this was the last attempt


@dataclass
class TaskResult:
    """Result of a successful task execution."""
    success: bool
    result: Any
    attempts: int  # total attempts made (1 = succeeded on first try)


def execute_with_retry(
    task_fn: Callable[..., T],
    args: dict[str, Any],
    retry_policy: RetryPolicy,
    task_name: str = "unknown_task",
    _sleep_fn: Callable[[float], None] = time.sleep,  # injectable for testing
) -> TaskResult:
    """
    Execute task_fn with retry logic according to retry_policy.

    PRECONDITIONS:
      - retry_policy.max_retries >= 0
      - retry_policy.retry_delay > timedelta(0)

    POSTCONDITIONS:
      - task_fn executed at most (max_retries + 1) times
      - On final failure, raises RetryExhausted with full attempt history
      - On success, returns TaskResult from first successful attempt
      - delay is bounded above by retry_policy.max_retry_delay at every attempt

    LOOP INVARIANT:
      - attempt strictly increases by 1 each iteration (loop always terminates)
      - delay is bounded above by max_retry_delay
      - errors contains exactly `attempt` entries at the start of each iteration
    """
    attempt = 0
    delay_seconds = retry_policy.retry_delay.total_seconds()
    max_delay_seconds = retry_policy.max_retry_delay.total_seconds()
    errors: list[AttemptError] = []

    while attempt <= retry_policy.max_retries:
        try:
            result = task_fn(**args)
            logger.info(
                "Task '%s' succeeded on attempt %d/%d",
                task_name, attempt + 1, retry_policy.max_retries + 1
            )
            return TaskResult(success=True, result=result, attempts=attempt + 1)

        except Exception as exc:
            # Check if this exception type is retryable
            exc_type_name = type(exc).__name__
            if (
                retry_policy.retryable_exceptions
                and exc_type_name not in retry_policy.retryable_exceptions
            ):
                logger.warning(
                    "Task '%s' raised non-retryable exception %s on attempt %d — re-raising immediately",
                    task_name, exc_type_name, attempt + 1
                )
                raise  # non-retryable: re-raise without consuming retry budget

            next_delay = delay_seconds if attempt < retry_policy.max_retries else 0.0
            errors.append(AttemptError(
                attempt=attempt,
                exception=exc,
                timestamp=datetime.now(timezone.utc),
                delay_before_next=next_delay,
            ))

            logger.warning(
                "Task '%s' failed on attempt %d/%d with %s: %s",
                task_name, attempt + 1, retry_policy.max_retries + 1,
                exc_type_name, exc
            )

            attempt += 1

            if attempt <= retry_policy.max_retries:
                logger.info(
                    "Retrying task '%s' in %.1fs (attempt %d/%d)",
                    task_name, delay_seconds, attempt + 1, retry_policy.max_retries + 1
                )
                _sleep_fn(delay_seconds)

                if retry_policy.retry_exponential_backoff:
                    delay_seconds = min(delay_seconds * 2, max_delay_seconds)

    raise RetryExhausted(task_name=task_name, attempt_errors=errors)
