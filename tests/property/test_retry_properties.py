"""
Property-based tests for the RetryPolicy executor.

Property 8: Retry Termination
  For any RetryPolicy with max_retries >= 0, execute_with_retry always terminates
  in at most (max_retries + 1) total execution attempts.
  Validates: Requirements 6.1

Property 9: Exponential Backoff Bounded by Max Delay
  For any RetryPolicy with retry_exponential_backoff=True, the retry delay at
  every attempt is bounded above by RetryPolicy.max_retry_delay.
  Validates: Requirements 6.2, 6.3

Property 10: Non-Retryable Exception Propagation
  For any exception whose type is not listed in retryable_exceptions,
  execute_with_retry re-raises immediately without consuming any retry attempts.
  Validates: Requirements 6.4
"""
import pytest
from datetime import timedelta
from hypothesis import given, settings, assume
from hypothesis import strategies as st

from plugins.models import RetryPolicy, RetryExhausted
from plugins.retry import execute_with_retry, TaskResult


# ---------------------------------------------------------------------------
# Hypothesis strategies
# ---------------------------------------------------------------------------

retry_policy_strategy = st.builds(
    RetryPolicy,
    max_retries=st.integers(min_value=0, max_value=10),
    retry_delay=st.builds(timedelta, seconds=st.floats(min_value=0.001, max_value=1.0)),
    retry_exponential_backoff=st.booleans(),
    max_retry_delay=st.builds(timedelta, seconds=st.floats(min_value=1.0, max_value=10.0)),
    retryable_exceptions=st.just([]),  # empty = all retryable
)


# ---------------------------------------------------------------------------
# Property 8: Retry Termination
# ---------------------------------------------------------------------------

@given(retry_policy_strategy)
@settings(max_examples=200)
def test_retry_always_terminates_on_success(policy: RetryPolicy):
    """
    Property 8 (success path): execute_with_retry terminates after exactly 1 attempt
    when task_fn succeeds immediately.

    **Validates: Requirements 6.1**
    """
    call_count = [0]

    def always_succeeds(**kwargs):
        call_count[0] += 1
        return "ok"

    result = execute_with_retry(
        always_succeeds, {}, policy, _sleep_fn=lambda s: None
    )
    assert result.success is True
    assert result.attempts == 1
    assert call_count[0] == 1


@given(retry_policy_strategy)
@settings(max_examples=200)
def test_retry_terminates_within_max_attempts_on_failure(policy: RetryPolicy):
    """
    Property 8 (failure path): execute_with_retry raises RetryExhausted after
    at most (max_retries + 1) total attempts when task_fn always fails.

    **Validates: Requirements 6.1**
    """
    call_count = [0]

    def always_fails(**kwargs):
        call_count[0] += 1
        raise ValueError("always fails")

    with pytest.raises(RetryExhausted) as exc_info:
        execute_with_retry(
            always_fails, {}, policy, _sleep_fn=lambda s: None
        )

    # POSTCONDITION: at most max_retries + 1 attempts
    assert call_count[0] <= policy.max_retries + 1
    # POSTCONDITION: RetryExhausted contains exactly call_count attempt records
    assert len(exc_info.value.attempt_errors) == call_count[0]


@given(retry_policy_strategy, st.integers(min_value=0, max_value=10))
@settings(max_examples=200)
def test_retry_succeeds_on_nth_attempt(policy: RetryPolicy, succeed_on: int):
    """
    Property 8 (partial retry): if task_fn succeeds on attempt N,
    execute_with_retry returns after exactly N+1 total calls.

    **Validates: Requirements 6.1**
    """
    assume(succeed_on <= policy.max_retries)
    call_count = [0]

    def succeeds_on_nth(**kwargs):
        call_count[0] += 1
        if call_count[0] - 1 < succeed_on:
            raise ValueError("not yet")
        return "success"

    result = execute_with_retry(
        succeeds_on_nth, {}, policy, _sleep_fn=lambda s: None
    )
    assert result.success is True
    assert result.attempts == succeed_on + 1
    assert call_count[0] == succeed_on + 1


# ---------------------------------------------------------------------------
# Property 9: Exponential Backoff Bounded by Max Delay
# ---------------------------------------------------------------------------

@given(retry_policy_strategy)
@settings(max_examples=200)
def test_exponential_backoff_never_exceeds_max_delay(policy: RetryPolicy):
    """
    Property 9: All sleep durations must be <= max_retry_delay.

    **Validates: Requirements 6.2, 6.3**
    """
    assume(policy.retry_exponential_backoff)
    assume(policy.max_retries > 0)

    sleep_calls: list[float] = []

    def always_fails(**kwargs):
        raise ValueError("fail")

    with pytest.raises(RetryExhausted):
        execute_with_retry(
            always_fails, {}, policy,
            _sleep_fn=lambda s: sleep_calls.append(s)
        )

    max_delay_seconds = policy.max_retry_delay.total_seconds()
    for sleep_duration in sleep_calls:
        assert sleep_duration <= max_delay_seconds + 1e-9, (
            f"Sleep duration {sleep_duration}s exceeded max_retry_delay {max_delay_seconds}s"
        )


@given(retry_policy_strategy)
@settings(max_examples=200)
def test_backoff_delay_is_non_decreasing(policy: RetryPolicy):
    """
    Property 9 (monotonicity): with exponential backoff, each sleep duration
    must be >= the previous one (delays only grow or stay the same).

    **Validates: Requirements 6.2, 6.3**
    """
    assume(policy.retry_exponential_backoff)
    assume(policy.max_retries >= 2)

    sleep_calls: list[float] = []

    def always_fails(**kwargs):
        raise ValueError("fail")

    with pytest.raises(RetryExhausted):
        execute_with_retry(
            always_fails, {}, policy,
            _sleep_fn=lambda s: sleep_calls.append(s)
        )

    for i in range(1, len(sleep_calls)):
        assert sleep_calls[i] >= sleep_calls[i - 1] - 1e-9, (
            f"Delay decreased: {sleep_calls[i-1]}s -> {sleep_calls[i]}s at attempt {i}"
        )


# ---------------------------------------------------------------------------
# Property 10: Non-Retryable Exception Propagation
# ---------------------------------------------------------------------------

@given(retry_policy_strategy)
@settings(max_examples=200)
def test_non_retryable_exception_propagates_immediately(policy: RetryPolicy):
    """
    Property 10: When retryable_exceptions is set and the raised exception type
    is NOT in the list, it must be re-raised immediately (0 retries consumed).

    **Validates: Requirements 6.4**
    """
    # Use a non-empty retryable_exceptions list that does NOT include TypeError
    policy_with_allowlist = RetryPolicy(
        max_retries=policy.max_retries,
        retry_delay=policy.retry_delay,
        retry_exponential_backoff=policy.retry_exponential_backoff,
        max_retry_delay=policy.max_retry_delay,
        retryable_exceptions=["ValueError", "ConnectionError"],  # TypeError NOT included
    )

    call_count = [0]

    def raises_type_error(**kwargs):
        call_count[0] += 1
        raise TypeError("non-retryable!")

    with pytest.raises(TypeError, match="non-retryable"):
        execute_with_retry(
            raises_type_error, {}, policy_with_allowlist,
            _sleep_fn=lambda s: None
        )

    # POSTCONDITION: exactly 1 attempt — no retries consumed
    assert call_count[0] == 1


@given(retry_policy_strategy)
@settings(max_examples=200)
def test_retryable_exception_consumes_retry_budget(policy: RetryPolicy):
    """
    Property 10 (inverse): when exception IS in retryable_exceptions,
    all retry budget is consumed before raising RetryExhausted.

    **Validates: Requirements 6.4**
    """
    assume(policy.max_retries > 0)

    policy_with_allowlist = RetryPolicy(
        max_retries=policy.max_retries,
        retry_delay=policy.retry_delay,
        retry_exponential_backoff=policy.retry_exponential_backoff,
        max_retry_delay=policy.max_retry_delay,
        retryable_exceptions=["ValueError"],
    )

    call_count = [0]

    def raises_value_error(**kwargs):
        call_count[0] += 1
        raise ValueError("retryable!")

    with pytest.raises(RetryExhausted):
        execute_with_retry(
            raises_value_error, {}, policy_with_allowlist,
            _sleep_fn=lambda s: None
        )

    assert call_count[0] == policy.max_retries + 1
